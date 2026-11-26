#include <atomic>
#include <chrono>
#include <climits>
#include <condition_variable>
#include <csignal>
#include <ctime>
#include <fstream>
#include <iostream>
#include <map>
#include <random>
#include <sstream>
#include <thread>

#include "dbManager.h"
#include "json.hpp" // 使用 nlohmann/json 库
#include "log_manager.hpp"
#include "modbus_message_queue.h"
#include "mqttclient.h"

using json = nlohmann::json;

// ---------- 阈值配置（从 modbusmap.json 加载，key = 本地点表寄存器地址） ----------
struct ThresholdEntry {
  bool threshold = false; // 是否使能阈值
  bool has_upper = false;
  bool has_lower = false;
  int upper_threshold = 0;
  int lower_threshold = 0;
};
static std::map<int, ThresholdEntry> g_thresholdMap;

// 主机地址缓存（Slave 模式下从 /root/config/PLCMasterAddr 读取）
static std::string g_masterAddr;

// 告警主题
static constexpr const char* MQTT_TOPIC_WARNING = "database/allapp/notify/warning";

// ---------- 告警去重状态 ----------
// 每个寄存器维护"上次告警时刻"，用于 5 秒最小间隔去重
//   - 距离上次告警 < 5 秒  → 抑制（避免短时间重复）
//   - 距离上次告警 ≥ 5 秒  → 立即发布（满足实时性）
static std::map<int, std::chrono::steady_clock::time_point> g_lastWarningTimeMap;
static std::mutex g_warningTimeMutex;
static constexpr int WARNING_MIN_INTERVAL_SECONDS = 5;

std::atomic<bool> g_running{ true };
std::mutex g_mutex;
std::condition_variable g_cv;
bool g_need_flush = false;      // 由 reboot 请求设置，通知读取线程立即处理
bool g_flush_completed = false; // 表示处理已完成，用于等待

// -------------------------- 台账召测全局变量 --------------------------
DevListMsg g_queryDevList; // 点表队列，存储数据库查询结果
std::string g_localAddr;   // 本地设备地址缓存（address_tmp）
std::string g_deviceMode;  // 运行模式 Master/Slave

// ---------- 队列与落库策略配置 ----------
static constexpr size_t QUEUE_CAPACITY = 1000;            // 队列总容量（适配1秒/帧高频率场景）
static constexpr size_t QUEUE_FLUSH_THRESHOLD = 700;      // 落库触发阈值（70%占用率即触发）
static constexpr int QUEUE_FLUSH_MAX_INTERVAL_MS = 10000; // 最长落库间隔（10秒兜底）

// 同步控制
std::mutex g_tsMutex;
std::condition_variable g_tsCv;
bool g_tsNotifyReceived = false;
bool g_tsReplyReceived = false;
uint64_t g_reqTimestamp = 0;
uint16_t g_reqRegister = 0;
std::string g_reqAddr; // 发起召测的设备地址

static void onSignal(int /*sig*/) { g_running = false; }

// ---------- 从 modbusmap.json 加载阈值信息 ----------
// 遍历 collection_channels 下所有通道的所有设备的所有 register_mapping，
// 以 local_point_table_addr 为键收集 (upper_threshold / lower_threshold)。
// 任一字段存在（is_number）即认为该寄存器需要做阈值判定（threshold = true）。
// 字段不存在或类型不对时静默跳过（不影响程序执行，符合需求 1）。
static bool loadThresholdsFromModbusMap(const std::string& path)
{
  std::ifstream file(path);
  if (!file.is_open()) {
    LOG_WARN("loadThresholds: cannot open modbusmap: " + path);
    return false;
  }
  try {
    json root;
    file >> root;
    if (!root.contains("collection_channels") || !root["collection_channels"].is_object()) {
      LOG_WARN("loadThresholds: modbusmap missing collection_channels");
      return false;
    }

    g_thresholdMap.clear();
    const auto& channels = root["collection_channels"];
    for (auto it = channels.begin(); it != channels.end(); ++it) {
      const auto& channelData = it.value();
      if (!channelData.is_array()) continue;

      for (const auto& device : channelData) {
        if (!device.is_object()) continue;
        if (!device.contains("register_mapping") || !device["register_mapping"].is_array()) continue;

        for (const auto& reg : device["register_mapping"]) {
          if (!reg.is_object()) continue;
          if (!reg.contains("local_point_table_addr") || !reg["local_point_table_addr"].is_number_integer()) {
            continue;
          }
          int localAddr = reg["local_point_table_addr"].get<int>();

          ThresholdEntry entry;
          // 可选字段：upper_threshold / lower_threshold 存在则记录；不存在则忽略
          if (reg.contains("upper_threshold") && reg["upper_threshold"].is_number()) {
            entry.has_upper = true;
            entry.upper_threshold = static_cast<int>(reg["upper_threshold"].get<double>());
            entry.threshold = true;
          }
          if (reg.contains("lower_threshold") && reg["lower_threshold"].is_number()) {
            entry.has_lower = true;
            entry.lower_threshold = static_cast<int>(reg["lower_threshold"].get<double>());
            entry.threshold = true;
          }
          g_thresholdMap[localAddr] = entry;
        }
      }
    }
    LOG_INFO("loadThresholds: loaded " + std::to_string(g_thresholdMap.size()) + " threshold entries.");
    return true;
  } catch (const std::exception& e) {
    LOG_ERROR("loadThresholds exception: " + std::string(e.what()));
    return false;
  }
}

// ---------- 将阈值信息填充到解析后的消息中 ----------
static void applyThresholds(ModbusMasterMsg& msg)
{
  for (auto& reg : msg.register_map) {
    auto it = g_thresholdMap.find(reg.address);
    if (it != g_thresholdMap.end()) {
      reg.threshold = it->second.threshold;
      reg.has_upper = it->second.has_upper;
      reg.has_lower = it->second.has_lower;
      reg.upper_threshold = it->second.upper_threshold;
      reg.lower_threshold = it->second.lower_threshold;
    } else {
      // 该寄存器未配置阈值：明确置为 false，保证下游逻辑一致
      reg.threshold = false;
      reg.has_upper = false;
      reg.has_lower = false;
      reg.upper_threshold = 0;
      reg.lower_threshold = 0;
    }
  }
}

// ---------- "YYYYMMDDHHMMSS" -> Unix 秒级时间戳 ----------
static uint64_t yyyymmddhhmmssToUnix(const std::string& ts)
{
  if (ts.size() != 14) {
    LOG_WARN("yyyymmddhhmmssToUnix: invalid length: " + ts);
    return 0;
  }
  try {
    std::tm tm = {};
    tm.tm_year = std::stoi(ts.substr(0, 4)) - 1900;
    tm.tm_mon = std::stoi(ts.substr(4, 2)) - 1;
    tm.tm_mday = std::stoi(ts.substr(6, 2));
    tm.tm_hour = std::stoi(ts.substr(8, 2));
    tm.tm_min = std::stoi(ts.substr(10, 2));
    tm.tm_sec = std::stoi(ts.substr(12, 2));
    tm.tm_isdst = -1;
    std::time_t t = std::mktime(&tm);
    if (t == -1) {
      LOG_WARN("yyyymmddhhmmssToUnix: mktime failed: " + ts);
      return 0;
    }
    return static_cast<uint64_t>(t);
  } catch (const std::exception& e) {
    LOG_ERROR("yyyymmddhhmmssToUnix exception: " + std::string(e.what()));
    return 0;
  }
}

// ---------- 读取主机地址（/root/config/PLCMasterAddr） ----------
static bool loadMasterAddrFromFile(std::string& out)
{
  std::ifstream file("/root/config/PLCMasterAddr");
  if (!file.is_open()) {
    LOG_WARN("loadMasterAddrFromFile: cannot open /root/config/PLCMasterAddr");
    return false;
  }
  std::string content;
  std::getline(file, content);
  // 去除首尾空白
  while (!content.empty() && (content.back() == '\n' || content.back() == '\r' || content.back() == ' ')) {
    content.pop_back();
  }
  size_t start = 0;
  while (start < content.size() && (content[start] == ' ' || content[start] == '\t')) ++start;
  content = content.substr(start);

  if (content.length() != 12) {
    LOG_WARN("loadMasterAddrFromFile: invalid addr length: " + content);
    return false;
  }
  out = content;
  return true;
}

// ---------- 随机 token（uint16_t，非 0） ----------
static uint16_t generateRandomToken()
{
  static std::random_device rd;
  static std::mt19937 gen(rd());
  static std::uniform_int_distribution<uint32_t> dist(0, 0xFFFF);
  uint16_t t = static_cast<uint16_t>(dist(gen));
  return (t == 0) ? 1 : t;
}

// ---------- 阈值校验并发布告警（实时 + 5 秒最小间隔去重） ----------
// 策略：
//   1. 每帧报文到达即判断，不等待队列批次处理；
//   2. 每个寄存器维护独立的"上次告警时刻"；
//   3. 距离上次告警 < 5 秒 → 抑制；否则 → 立即发布；
//   4. 若中间有多帧超阈值但都在 5 秒内，仅第一帧发出告警；
//   5. 若报文间隔 ≥ 5 秒（本场景 10 秒），则每帧都发一次告警，符合"下一帧超阈值继续发"需求。
//
// 线程安全：本函数由 MQTT 回调线程调用（mosquitto loop 单线程），
//           内部对 g_lastWarningTimeMap 加锁，防御未来引入其它调用方。
static void checkAndPublishWarnings(const ModbusMasterMsg& msg, MqttClient& client)
{
  // 仅在 Slave 模式下发送告警
  if (g_deviceMode != "Slave") return;

  // 懒加载主机地址（一次加载后缓存，之后一直复用）
  if (g_masterAddr.empty()) {
    if (!loadMasterAddrFromFile(g_masterAddr)) {
      LOG_WARN("checkAndPublishWarnings: master addr not available, skip warnings for this msg");
      return;
    }
    LOG_INFO("Master addr loaded: " + g_masterAddr);
  }

  // 时间戳转换（一次即可，用于告警报文中的 timestamp 字段）
  uint64_t tsUnix = yyyymmddhhmmssToUnix(msg.timestamp);
  auto now = std::chrono::steady_clock::now();

  for (const auto& reg : msg.register_map) {
    // 仅对 threshold = true 的节点做判定
    if (!reg.threshold) continue;

    // ---------- 1. 判定是否触发 ----------
    bool upper_triggered = reg.has_upper && reg.value > reg.upper_threshold;
    bool lower_triggered = reg.has_lower && reg.value < reg.lower_threshold;
    if (!upper_triggered && !lower_triggered) continue;

    int triggered_threshold = upper_triggered ? reg.upper_threshold : reg.lower_threshold;

    // ---------- 2. 5 秒最小间隔去重 ----------
    {
      std::lock_guard<std::mutex> lock(g_warningTimeMutex);
      auto it = g_lastWarningTimeMap.find(reg.address);
      if (it != g_lastWarningTimeMap.end()) {
        auto elapsedSec = std::chrono::duration_cast<std::chrono::seconds>(now - it->second).count();
        if (elapsedSec < WARNING_MIN_INTERVAL_SECONDS) {
          // 距上次告警不足 5 秒 → 抑制
          LOG_DEBUG("Warning suppressed (interval=" + std::to_string(elapsedSec)
                    + "s < 5s): register=" + std::to_string(reg.address) + ", value=" + std::to_string(reg.value));
          continue;
        }
      }
      // 允许发布：更新时刻
      g_lastWarningTimeMap[reg.address] = now;
    }

    // ---------- 3. 构造并发布告警报文 ----------
    json warning;
    warning["token"] = generateRandomToken();
    warning["addr"] = g_masterAddr;
    warning["deep"] = 0; // 新增 deep 字段，默认值为 0
    warning["register"] = reg.address;
    warning["threshold"] = triggered_threshold;
    warning["timestamp"] = tsUnix;
    warning["value"] = reg.value;

    std::string payload = warning.dump();
    if (client.publish(MQTT_TOPIC_WARNING, payload, 0, false)) {
      LOG_INFO("Warning published (realtime): topic=" + std::string(MQTT_TOPIC_WARNING) + ", payload=" + payload);
      printf("[告警] 实时发布: %s\n", payload.c_str());
    } else {
      LOG_ERROR("Failed to publish warning: " + payload);
    }
  }
}

// ---------- 加载本地配置 plcLocalConfig.json（优化版：带重试、完整性校验） ----------
static bool loadPlcLocalConfig(const std::string& path)
{
  constexpr int MAX_RETRIES = 10;
  constexpr int RETRY_INTERVAL_MS = 3000;

  for (int attempt = 1; attempt <= MAX_RETRIES; ++attempt) {
    std::ifstream file(path);
    if (!file.is_open()) {
      if (attempt < MAX_RETRIES) {
        LOG_WARN("loadPlcLocalConfig: cannot open file (attempt " + std::to_string(attempt) + "/"
                 + std::to_string(MAX_RETRIES) + "), retry in " + std::to_string(RETRY_INTERVAL_MS) + "ms");
        std::this_thread::sleep_for(std::chrono::milliseconds(RETRY_INTERVAL_MS));
        continue;
      }
      LOG_ERROR("loadPlcLocalConfig: cannot open file after " + std::to_string(MAX_RETRIES) + " attempts: " + path);
      return false;
    }

    // 读取全部内容，避免边写边读的半截文件
    std::string content((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
    file.close();

    // 空文件直接重试
    if (content.empty()) {
      if (attempt < MAX_RETRIES) {
        LOG_WARN("loadPlcLocalConfig: empty file (attempt " + std::to_string(attempt) + "/"
                 + std::to_string(MAX_RETRIES) + "), retry...");
        std::this_thread::sleep_for(std::chrono::milliseconds(RETRY_INTERVAL_MS));
        continue;
      }
      LOG_ERROR("loadPlcLocalConfig: file is empty after all attempts: " + path);
      return false;
    }

    // 解析JSON
    try {
      json root = json::parse(content);

      // 校验 address 字段
      if (!root.contains("address") || !root["address"].is_string()) {
        if (attempt < MAX_RETRIES) {
          LOG_WARN("loadPlcLocalConfig: missing 'address' field (attempt " + std::to_string(attempt) + "/"
                   + std::to_string(MAX_RETRIES) + "), retry...");
          std::this_thread::sleep_for(std::chrono::milliseconds(RETRY_INTERVAL_MS));
          continue;
        }
        LOG_ERROR("loadPlcLocalConfig: missing 'address' field after all attempts");
        return false;
      }
      std::string addr = root["address"].get<std::string>();
      if (addr.length() != 12) {
        LOG_ERROR("loadPlcLocalConfig: invalid address length: " + addr + " (expect 12 hex chars)");
        return false;
      }

      // 校验 mode 字段
      if (!root.contains("mode") || !root["mode"].is_string()) {
        if (attempt < MAX_RETRIES) {
          LOG_WARN("loadPlcLocalConfig: missing 'mode' field (attempt " + std::to_string(attempt) + "/"
                   + std::to_string(MAX_RETRIES) + "), retry...");
          std::this_thread::sleep_for(std::chrono::milliseconds(RETRY_INTERVAL_MS));
          continue;
        }
        LOG_ERROR("loadPlcLocalConfig: missing 'mode' field after all attempts");
        return false;
      }
      std::string mode = root["mode"].get<std::string>();
      if (mode != "Master" && mode != "Slave") {
        LOG_ERROR("loadPlcLocalConfig: invalid mode value: " + mode);
        return false;
      }

      // 全部校验通过，赋值全局变量
      g_localAddr = addr;
      g_deviceMode = mode;
      LOG_INFO("Load plcLocalConfig success: address=" + g_localAddr + ", mode=" + g_deviceMode + " (attempt "
               + std::to_string(attempt) + ")");
      return true;

    } catch (const json::parse_error& e) {
      if (attempt < MAX_RETRIES) {
        LOG_WARN("loadPlcLocalConfig: JSON parse error (attempt " + std::to_string(attempt) + "/"
                 + std::to_string(MAX_RETRIES) + "): " + std::string(e.what()) + ", retry...");
        std::this_thread::sleep_for(std::chrono::milliseconds(RETRY_INTERVAL_MS));
        continue;
      }
      LOG_ERROR("loadPlcLocalConfig: JSON parse error after all attempts: " + std::string(e.what()));
      return false;
    } catch (const std::exception& e) {
      LOG_ERROR("loadPlcLocalConfig: unexpected error: " + std::string(e.what()));
      return false;
    }
  }

  return false;
}

// 台账召测工作线程
void tsQueryWorker(DataBaseManager& dbManager, MqttClient& mqttClient)
{
  LOG_INFO("Timestamp query worker thread started.");

  while (g_running) {
    // ---------------- 1. 等待并快照请求参数 ----------------
    uint64_t reqTimestamp = 0;
    uint16_t reqRegister = 0;
    std::string reqAddr;

    {
      std::unique_lock<std::mutex> lock(g_tsMutex);
      g_tsCv.wait(lock, []() { return g_tsNotifyReceived || !g_running; });
      if (!g_running) break;

      // 快照本次请求参数（避免处理过程中被 MQTT 回调覆盖）
      reqTimestamp = g_reqTimestamp;
      reqRegister = g_reqRegister;
      reqAddr = g_reqAddr;

      // 重置控制标志，准备本次任务
      g_tsNotifyReceived = false;
      g_tsReplyReceived = false;
    }

    LOG_INFO("Start process query: ts=" + std::to_string(reqTimestamp) + ", reg=" + std::to_string(reqRegister)
             + ", requester=" + reqAddr + ", localAddr=" + g_localAddr);

    // ---------------- 2. 跨通道查询数据库 ----------------
    std::vector<RegisterMap> queryResult
      = dbManager.queryByTimestampAndRegister(reqTimestamp, reqRegister, g_localAddr);

    // ---------------- 3. 存入点表队列 ----------------
    g_queryDevList.clear();
    for (const auto& entry : queryResult) { g_queryDevList.addRegisterMapEntry(entry); }
    size_t total = g_queryDevList.size();
    LOG_INFO("Loaded " + std::to_string(total) + " records into devList queue.");

    // ---------------- 4. 无数据：发送无效结束帧（status=3） ----------------
    if (total == 0) {
      LOG_WARN("No matching records for ts=" + std::to_string(reqTimestamp) + ", reg=" + std::to_string(reqRegister)
               + ", send INVALID end frame (status=3).");

      json endFrame;
      endFrame["addr"] = reqAddr;
      endFrame["deep"] = 0;
      endFrame["status"] = 3; // 3 = 当前帧无效（数据库无匹配数据）
      endFrame["register"] = 0;
      endFrame["value"] = 0;
      endFrame["timestamp"] = reqTimestamp;
      std::string payload = endFrame.dump();

      std::this_thread::sleep_for(std::chrono::milliseconds(1000));
      if (mqttClient.publish("database/plcManager/report/dataTimestamp", payload, 0, false)) {
        LOG_INFO("Published invalid end frame (status=3): " + payload);
      } else {
        LOG_ERROR("Publish invalid end frame failed: " + payload);
      }
      continue;
    }

    // ---------------- 5. 逐帧上报 + 等待应答 ----------------
    enum class Result { Completed, Timeout, Aborted };
    Result result = Result::Completed;

    for (size_t i = 0; i < total; ++i) {
      if (!g_running) {
        result = Result::Aborted;
        break;
      }

      RegisterMap entry;
      if (!g_queryDevList.getRegisterMap(i, entry)) {
        LOG_ERROR("Get register failed at index " + std::to_string(i));
        result = Result::Aborted;
        break;
      }

      // status: 0 = 中间帧，1 = 最后一帧（正常），3 = 无效帧（无数据时单独发送）
      int status = (i == total - 1) ? 1 : 0;

      // 构造上报报文
      json frame;
      frame["addr"] = reqAddr;
      frame["deep"] = 0;
      frame["status"] = status;
      frame["register"] = entry.registerAddr;
      frame["value"] = entry.value;
      frame["timestamp"] = entry.timestamp_unix;
      std::string payload = frame.dump();

      LOG_INFO("Prepare frame " + std::to_string(i + 1) + "/" + std::to_string(total)
               + ": reg=" + std::to_string(entry.registerAddr) + ", value=" + std::to_string(entry.value)
               + ", status=" + std::to_string(status) + ", ts=" + std::to_string(entry.timestamp_unix));

      // 发送前等待 1000ms
      std::this_thread::sleep_for(std::chrono::milliseconds(1000));

      // 清空应答标志（必须在发布前完成，避免旧标志导致误判）
      {
        std::lock_guard<std::mutex> lock(g_tsMutex);
        g_tsReplyReceived = false;
      }

      // 发布当前帧
      if (!mqttClient.publish("database/plcManager/report/dataTimestamp", payload, 0, false)) {
        LOG_ERROR("Publish frame " + std::to_string(i + 1) + "/" + std::to_string(total) + " failed: " + payload);
        result = Result::Aborted;
        break;
      }
      LOG_INFO("Published frame " + std::to_string(i + 1) + "/" + std::to_string(total) + ": " + payload);

      // 最后一帧不再等待应答
      if (status == 1) {
        LOG_INFO("Last frame sent (status=1), task done without waiting reply.");
        break;
      }

      // 等待应答：reply/dataTimestamp 或 reply/dataList，超时 10 秒
      {
        std::unique_lock<std::mutex> waitLock(g_tsMutex);
        bool gotReply
          = g_tsCv.wait_for(waitLock, std::chrono::seconds(10), []() { return g_tsReplyReceived || !g_running; });

        if (!g_running) {
          result = Result::Aborted;
          break;
        }
        if (!gotReply) {
          LOG_ERROR("Wait reply timeout at frame " + std::to_string(i + 1) + "/" + std::to_string(total)
                    + ", abort current task, back to listen notify/dataTimestamp.");
          result = Result::Timeout;
          break;
        }
        LOG_INFO("Reply received for frame " + std::to_string(i + 1) + ", continue next frame.");
      }
    }

    // ---------------- 6. 任务收尾日志 ----------------
    switch (result) {
    case Result::Completed:
      LOG_INFO("Timestamp query task completed: total=" + std::to_string(total) + ", ts=" + std::to_string(reqTimestamp)
               + ", addr=" + reqAddr);
      break;
    case Result::Timeout:
      LOG_WARN("Timestamp query task aborted by timeout: ts=" + std::to_string(reqTimestamp) + ", addr=" + reqAddr);
      break;
    case Result::Aborted:
      LOG_WARN("Timestamp query task aborted (running=false or publish failed): ts=" + std::to_string(reqTimestamp)
               + ", addr=" + reqAddr);
      break;
    }
  }

  LOG_INFO("Timestamp query worker thread exited.");
}

// 解析 JSON 为 ModbusMasterMsg，严格按照新 RegisterItem 结构
bool parseModbusMsg(const json& j, ModbusMasterMsg& msg)
{
  try {
    // ---------- 基本字段校验（无需修改） ----------
    if (!j.contains("id") || !j["id"].is_number_integer()) { return false; }
    msg.id = j["id"].get<int>();

    if (!j.contains("channel") || !j["channel"].is_number_integer()) { return false; }
    msg.channel = j["channel"].get<int>();

    if (!j.contains("pdu_addr") || !j["pdu_addr"].is_number_integer()) { return false; }
    msg.pdu_addr = j["pdu_addr"].get<int>();

    if (!j.contains("pdu_func") || !j["pdu_func"].is_number_integer()) { return false; }
    msg.pdu_func = j["pdu_func"].get<int>();

    if (!j.contains("pdu_data") || !j["pdu_data"].is_string()) { return false; }
    msg.pdu_data = j["pdu_data"].get<std::string>();

    if (!j.contains("timestamp") || !j["timestamp"].is_string()) { return false; }
    msg.timestamp = j["timestamp"].get<std::string>();

    // ---------- register_map 解析 ----------
    if (!j.contains("register_map") || !j["register_map"].is_array()) { return false; }

    msg.register_map.clear();

    for (const auto& item : j["register_map"]) {
      if (!item.is_object()) { return false; }

      // ★ 关键修复：使用存在性标志替代 sentinel
      bool has_address = false;
      bool has_map_addr = false;
      bool has_value = false;
      bool has_description = false;

      int address = 0;
      int map_addr = 0;
      int value = 0;
      std::string description;

      for (auto it = item.begin(); it != item.end(); ++it) {
        const std::string& key = it.key();

        if (key == "value") {
          if (!it.value().is_number_integer()) { return false; }
          value = it.value().get<int>();
          has_value = true;
        } else if (key == "description") {
          if (!it.value().is_string()) { return false; }
          description = it.value().get<std::string>();
          has_description = true;
        } else {
          // 其他键视为本地寄存器地址（字符串形式的数字，如 "0"、"4000"）
          if (!it.value().is_number_integer()) { return false; }
          try {
            address = std::stoi(key);
          } catch (...) {
            return false;
          }
          map_addr = it.value().get<int>();
          has_address = true;
          has_map_addr = true;
        }
      }

      // 使用存在性标志进行校验
      if (!has_address || !has_map_addr || !has_value || !has_description) {
        printf("error file: %s, line num: %d\n", __FILE__, __LINE__);
        return false;
      }

      ModbusMasterMsg::RegisterItem reg;
      reg.address = address;
      reg.map_addr = map_addr;
      reg.value = value; // ← 可正确接收 -1
      reg.description = description;
      msg.register_map.push_back(reg);
    }
    return true;
  } catch (const std::exception& e) {
    LOG_WARN("JSON parse exception: " + std::string(e.what()));
    return false;
  }
}

int main()
{
  // ---------- 注册信号处理，保证 Ctrl+C 能优雅退出 ----------
  std::signal(SIGINT, onSignal);
  std::signal(SIGTERM, onSignal);

  // 初始化日志（可调整参数）
  if (!LogManager::getInstance().init(LogLevel::INFO, "/root/log/database.log", 1024 * 1024, 3600, 10)) {
    std::cerr << "LogManager init failed!" << std::endl;
    return -1;
  }

  // 加载本地设备配置
  if (!loadPlcLocalConfig("/root/config/plcLocalConfig.json")) {
    std::cerr << "Load plcLocalConfig failed!" << std::endl;
    return -1;
  }

  // 加载 modbusmap.json 中的阈值配置（可选，不存在不影响程序执行）
  if (!loadThresholdsFromModbusMap("/root/config/modbusmap.json")) {
    LOG_WARN("loadThresholdsFromModbusMap failed, threshold check will be disabled.");
  }

  bool isSlave = (g_deviceMode == "Slave");

  // 使用 DevListMsg 缓存本机地址（与需求 2 一致：用 devListMsg.h 的功能保存地址）
  // loadPlcLocalConfig 已经把 address 解析到 g_localAddr；
  // 这里再调用一次 DevListMsg::loadDevAddrFromConfig 以保证 devAddr 也能从 DevListMsg 获取。
  {
    DevListMsg tmp;
    if (tmp.loadDevAddrFromConfig("/root/config/plcLocalConfig.json")) {
      LOG_INFO("DevListMsg cached devAddr = " + tmp.getDevAddrString());
    } else {
      LOG_WARN("DevListMsg::loadDevAddrFromConfig failed, use g_localAddr = " + g_localAddr);
    }
  }

  LOG_INFO("Application started. mode=" + g_deviceMode);

  DataBaseManager dbManager(2, 10, "/root/data");

  MessageQueue mq(QUEUE_CAPACITY, false);

  MqttClient client("database_reader");
  client.setServer("localhost", 1883);

  client.setConnectCallback([]() { LOG_INFO("Connected to MQTT broker."); });

  // 消息回调：根据主题分别处理
  client.setMessageCallback([&mq, &client, &isSlave](const std::string& topic, const std::string& payload) {
    LOG_INFO("Received message on topic: " + topic);
    LOG_INFO("Received message payload: " + payload);

    // 处理 keepAlive 请求（原有功能）
    if (topic == "modbusMaster/database/request/keepAlive") {
      try {
        json j = json::parse(payload);
        if (j.contains("token") && j["token"].is_number_integer()) {
          int token = j["token"].get<int>();
          LOG_INFO("Valid keepAlive request with token=" + std::to_string(token));
          // 构造响应
          json response;
          response["token"] = token;
          response["status"] = "ready";
          std::string response_str = response.dump();
          // 发布响应
          if (client.publish("database/modbusMaster/response/keepAlive", response_str, 0, false)) {
            LOG_INFO("Published keepAlive response: " + response_str);
          } else {
            LOG_ERROR("Failed to publish keepAlive response");
          }
        } else {
          LOG_WARN("KeepAlive request missing 'token' field or token not integer");
        }
      } catch (const json::parse_error& e) {
        LOG_WARN("Failed to parse keepAlive payload: " + std::string(e.what()));
      } catch (const std::exception& e) {
        LOG_WARN("Unexpected error in keepAlive handler: " + std::string(e.what()));
      }
      return; // 处理完 keepAlive 后不再继续
    }

    // 处理 reboot 请求（新增功能）
    if (topic == "httpserver/database/request/reboot") {
      try {
        json j = json::parse(payload);
        if (j.contains("token") && j["token"].is_number_integer()) {
          int token = j["token"].get<int>();
          LOG_INFO("Valid reboot request with token=" + std::to_string(token));
          // 记录 token 值（可存储到全局变量，此处仅记录日志）
          // 唤醒读取线程，立即处理队列并落盘
          {
            std::lock_guard<std::mutex> lock(g_mutex);
            g_need_flush = true;
            g_flush_completed = false;
          }
          g_cv.notify_one(); // 唤醒读取线程
          // 等待读取线程完成处理（确保入库完成后再返回响应）
          {
            std::unique_lock<std::mutex> lock(g_mutex);
            g_cv.wait(lock, [] { return g_flush_completed; });
          }
          // 构造响应
          json response;
          response["token"] = token;
          response["status"] = "ready";
          std::string response_str = response.dump();
          // 发布响应到 database/httpserver/response/reboot
          LOG_INFO("Published reboot response: " + response_str);
          if (client.publish("database/httpserver/response/reboot", response_str, 0, false)) {
            LOG_INFO("Published reboot response: " + response_str);
          } else {
            LOG_ERROR("Failed to publish reboot response");
          }
        } else {
          LOG_WARN("Reboot request missing 'token' field or token not integer");
        }
      } catch (const json::parse_error& e) {
        LOG_WARN("Failed to parse reboot payload: " + std::string(e.what()));
      } catch (const std::exception& e) {
        LOG_WARN("Unexpected error in reboot handler: " + std::string(e.what()));
      }
      return;
    }

    // 数据上报
    if (topic == "modbusMaster/database/report/data") {
      try {
        json j = json::parse(payload);
        ModbusMasterMsg msg;
        if (parseModbusMsg(j, msg)) {
          applyThresholds(msg);
          checkAndPublishWarnings(msg, client);

          // 入队并校验结果
          if (!mq.write(msg)) {
            LOG_ERROR("Enqueue failed! Queue full, msg id=" + std::to_string(msg.id) + ", timestamp=" + msg.timestamp);
          } else {
            LOG_INFO("Enqueued msg id=" + std::to_string(msg.id)
                     + ", registers=" + std::to_string(msg.register_map.size()));

            // 达到阈值则主动唤醒落库线程
            if (mq.size() >= QUEUE_FLUSH_THRESHOLD) {
              std::lock_guard<std::mutex> lock(g_mutex);
              g_cv.notify_one();
            }
          }
        } else {
          LOG_WARN("Invalid message format, discarded.");
        }
      } catch (const std::exception& e) {
        LOG_WARN("Unexpected error: " + std::string(e.what()));
      }
      return;
    }

    // 台账召测通知
    if (topic == "plcManager/database/notify/dataTimestamp" && isSlave) {
      try {
        json j = json::parse(payload);
        if (!j.contains("token") || !j["token"].is_number_integer() || !j.contains("timestamp")
            || !j["timestamp"].is_number_integer() || !j.contains("register") || !j["register"].is_number_integer()
            || !j.contains("addr") || !j["addr"].is_string()) {
          LOG_ERROR("Invalid dataTimestamp notify: bad fields format, payload=" + payload);
          return;
        }
        uint64_t ts = j["timestamp"].get<uint64_t>();
        int regVal = j["register"].get<int>();
        std::string addr = j["addr"].get<std::string>();

        if (regVal < 0 || regVal > 0xFFFF) {
          LOG_ERROR("Invalid register value: " + std::to_string(regVal));
          return;
        }
        if (addr.length() != 12) {
          LOG_ERROR("Invalid addr length: " + addr);
          return;
        }

        LOG_INFO("Received ts notify: token=" + std::to_string(j["token"].get<int>()) + ", ts=" + std::to_string(ts)
                 + ", reg=" + std::to_string(regVal) + ", addr=" + addr);

        {
          std::lock_guard<std::mutex> lock(g_tsMutex);
          g_reqTimestamp = ts;
          g_reqRegister = static_cast<uint16_t>(regVal);
          g_reqAddr = addr;
          g_tsNotifyReceived = true;
        }
        g_tsCv.notify_one();
      } catch (const json::parse_error& e) {
        LOG_ERROR("Parse ts notify failed: " + std::string(e.what()));
      } catch (const std::exception& e) {
        LOG_ERROR("Ts notify handler error: " + std::string(e.what()));
      }
      return;
    }

    // 应答报文
    if ((topic == "plcManager/database/reply/dataTimestamp" || topic == "plcManager/database/reply/dataList")
        && isSlave) {
      LOG_INFO("Received ts reply on topic: " + topic);
      {
        std::lock_guard<std::mutex> lock(g_tsMutex);
        g_tsReplyReceived = true;
      }
      g_tsCv.notify_all();
      return;
    }

    LOG_INFO("Ignored message on topic: " + topic);
  });

  if (!client.connect()) { LOG_ERROR("MQTT initial connection failed, will retry in run loop."); }
  client.subscribe("modbusMaster/database/report/data", 0);
  client.subscribe("modbusMaster/database/request/keepAlive", 0);
  client.subscribe("httpserver/database/request/reboot", 0); // 订阅 reboot 主题

  // Slave模式订阅台账相关主题
  if (isSlave) {
    client.subscribe("plcManager/database/notify/dataTimestamp", 0);
    client.subscribe("plcManager/database/reply/dataTimestamp", 0);
    client.subscribe("plcManager/database/reply/dataList", 0);
    LOG_INFO("Slave mode: subscribed all ts topics.");
  }

  // MQTT 运行线程
  std::thread mqtt_thread([&client]() { client.run(); });

  // 定时读取线程（自适应刷新：阈值触发 + 定时兜底 + reboot主动唤醒）
  std::thread reader_thread([&mq, &dbManager, &client]() {
    LOG_INFO("Reader thread started, capacity=" + std::to_string(QUEUE_CAPACITY)
             + ", flush threshold=" + std::to_string(QUEUE_FLUSH_THRESHOLD)
             + ", max interval=" + std::to_string(QUEUE_FLUSH_MAX_INTERVAL_MS) + "ms");

    while (g_running) {
      {
        std::unique_lock<std::mutex> lock(g_mutex);
        // 等待唤醒条件：主动reboot请求 / 队列达阈值 / 定时兜底 / 程序退出
        g_cv.wait_for(lock, std::chrono::milliseconds(QUEUE_FLUSH_MAX_INTERVAL_MS),
                      [&]() { return g_need_flush || mq.size() >= QUEUE_FLUSH_THRESHOLD || !g_running; });
        if (!g_running) break;
      }

      // 批量取出并落库
      size_t start_size = mq.size();
      if (start_size > 0) { LOG_INFO("Start flush queue, current size=" + std::to_string(start_size)); }

      // 原 reader_thread 中的写入循环替换为以下代码
      std::vector<ModbusMasterMsg> batchMsgs;
      ModbusMasterMsg msg;
      size_t processed = 0;

      // 一次性取出队列中所有消息
      while (mq.read(msg)) {
        batchMsgs.push_back(std::move(msg));
        processed++;
      }

      // 批量写入数据库（单事务包裹）
      if (!batchMsgs.empty()) {
        if (!dbManager.writeBatch(batchMsgs)) {
          LOG_ERROR("Batch write failed, total msgs=" + std::to_string(batchMsgs.size()));
        }
        LOG_INFO("Batch flush completed, processed=" + std::to_string(processed)
                 + ", remaining=" + std::to_string(mq.size()));
      }

      if (processed > 0) {
        LOG_INFO("Queue flush completed, processed=" + std::to_string(processed)
                 + ", remaining=" + std::to_string(mq.size()));
      }

      // 处理reboot请求的同步响应
      {
        std::lock_guard<std::mutex> lock(g_mutex);
        if (g_need_flush) {
          g_need_flush = false;
          g_flush_completed = true;
          g_cv.notify_all();
        }
      }
    }
    LOG_INFO("Reader thread exiting.");
  });

  // 启动台账召测工作线程（仅Slave模式）
  std::thread tsWorkerThread;
  if (isSlave) { tsWorkerThread = std::thread(tsQueryWorker, std::ref(dbManager), std::ref(client)); }

  LOG_INFO("Application is running. Press Ctrl+C to exit.");
  while (g_running) { std::this_thread::sleep_for(std::chrono::seconds(1)); }

  // -------------------------- 修复：优雅退出顺序 --------------------------
  LOG_INFO("Stopping application...");

  // 1. 先停止所有循环标志
  g_running = false;

  // 2. 唤醒所有等待中的线程
  g_tsCv.notify_all();
  g_cv.notify_all();

  // 3. 关闭 MQTT（让 mqtt_thread 的 run() 退出）
  client.stop();
  mqtt_thread.join();

  // 4. join 工作线程
  if (isSlave && tsWorkerThread.joinable()) { tsWorkerThread.join(); }
  if (reader_thread.joinable()) { reader_thread.join(); }

  LOG_INFO("Application exited.");
  return 0;
}