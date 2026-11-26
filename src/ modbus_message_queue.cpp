#include <algorithm>
#include "log_manager.hpp"
#include "modbus_message_queue.h"

MessageQueue::MessageQueue(size_t capacity, bool overwrite_on_full)
  : buffer_(capacity), head_(0), tail_(0), count_(0), overwrite_on_full_(overwrite_on_full)
{
  if (capacity == 0) { buffer_.resize(1); }
}

bool MessageQueue::write(const ModbusMasterMsg& msg)
{
  std::lock_guard<std::mutex> lock(mutex_);
  if (count_ == buffer_.size()) {
    if (!overwrite_on_full_) {
      // 不允许覆盖：返回失败并记录告警
      LOG_WARN("MessageQueue full! Reject msg id=" + std::to_string(msg.id) + ", current size=" + std::to_string(count_)
               + ", capacity=" + std::to_string(buffer_.size()));
      return false;
    }
    // 允许覆盖：覆盖最早节点并记录告警
    buffer_[head_] = msg;
    head_ = (head_ + 1) % buffer_.size();
    tail_ = (tail_ + 1) % buffer_.size();
    LOG_WARN("MessageQueue full, overwrite oldest msg, new id=" + std::to_string(msg.id));
    return true;
  }

  buffer_[tail_] = msg;
  tail_ = (tail_ + 1) % buffer_.size();
  ++count_;
  return true;
}

bool MessageQueue::read(ModbusMasterMsg& msg)
{
  std::lock_guard<std::mutex> lock(mutex_);
  if (count_ == 0) return false;
  msg = buffer_[head_];
  head_ = (head_ + 1) % buffer_.size();
  --count_;
  return true;
}

size_t MessageQueue::freeSize() const
{
  std::lock_guard<std::mutex> lock(mutex_);
  return buffer_.size() - count_;
}

size_t MessageQueue::size() const
{
  std::lock_guard<std::mutex> lock(mutex_);
  return count_;
}

size_t MessageQueue::capacity() const
{
  std::lock_guard<std::mutex> lock(mutex_);
  return buffer_.size();
}

void MessageQueue::clear()
{
  std::lock_guard<std::mutex> lock(mutex_);
  head_ = 0;
  tail_ = 0;
  count_ = 0;
  std::fill(buffer_.begin(), buffer_.end(), ModbusMasterMsg());
}