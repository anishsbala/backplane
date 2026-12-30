#pragma once

#include "task_record.h"

#include <hiredis/hiredis.h>

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include <stdexcept>

enum class Outcome { Invalid, Stale, Missing, Capacity, Integrity, Unavailable, Unknown };
struct StoreError : std::runtime_error {
  Outcome outcome;
  StoreError(Outcome code, const std::string& msg) : std::runtime_error(msg), outcome(code) {}
};

class RedisStore {
public:
  RedisStore(const std::string& host, int port, int lease_seconds);
  ~RedisStore();

  bool connect(std::string* error);

  bool submitTask(TaskRecord task, std::string* task_id, std::string* error);
  bool leaseTask(const std::string& worker_id, TaskRecord* task);
  bool heartbeat(const std::string& task_id, const std::string& worker_id, uint64_t generation);
  bool checkpoint(const std::string& task_id,
                  const std::string& worker_id,
                  uint64_t generation,
                  int64_t checkpoint,
                  int64_t partial_result,
                  int progress_percent);
  bool completeTask(const std::string& task_id,
                    const std::string& worker_id,
                    uint64_t generation,
                    bool success,
                    int64_t result,
                    const std::string& error);
  bool preemptIfHigherPriority(const std::string& task_id,
                               const std::string& worker_id,
                               uint64_t generation,
                               int* queued_priority);
  bool getTask(const std::string& task_id, TaskRecord* task);
  std::vector<TaskRecord> listTasks();
  std::vector<WorkerRecord> listWorkers();
  std::vector<EventRecord> listEvents(int limit);
  int requeueStaleTasks();

private:
  using Reply = std::unique_ptr<redisReply, decltype(&freeReplyObject)>;
  void openLocked();
  Reply call(std::vector<std::string> args);
  Reply evalLocked(std::vector<std::string> args);
  std::string host_;
  int port_;
  int lease_seconds_;
  redisContext* context_ = nullptr;
  std::mutex mutex_;
};
