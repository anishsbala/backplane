#include "redis_store.h"
#include "transition.h"

#include <algorithm>
#include <utility>

namespace {
using Args = std::vector<std::string>;
using std::to_string;

void require(bool condition) {
  if (!condition) throw StoreError(Outcome::Integrity, "malformed store response");
}
const redisReply& at(const redisReply& r, size_t index) {
  require(r.type == REDIS_REPLY_ARRAY && index < r.elements && r.element[index]);
  return *r.element[index];
}
std::string str(const redisReply& r) {
  require(r.type == REDIS_REPLY_STRING && r.str);
  return {r.str, r.len};
}
int64_t number(const redisReply& r) {
  require(r.type == REDIS_REPLY_INTEGER);
  return r.integer;
}
int small(const redisReply& r) {
  auto n = number(r);
  require(n >= 0 && n <= INT32_MAX);
  return static_cast<int>(n);
}
TaskRecord decode(const redisReply& r) {
  require(r.elements == 20);
  TaskRecord t;
  t.id = str(at(r, 0));
  t.name = str(at(r, 1));
  t.kind = small(at(r, 2));
  t.range_start = number(at(r, 3));
  t.range_end = number(at(r, 4));
  t.chunk_size = small(at(r, 5));
  t.priority = small(at(r, 6));
  t.max_attempts = small(at(r, 7));
  t.attempts = small(at(r, 8));
  t.preemptions = small(at(r, 9));
  t.status = str(at(r, 10));
  t.worker_id = str(at(r, 11));
  t.checkpoint = number(at(r, 12));
  t.result = number(at(r, 13));
  t.progress_percent = small(at(r, 14));
  t.error = str(at(r, 15));
  t.created_at = number(at(r, 16));
  t.updated_at = number(at(r, 17));
  t.lease_expires_at = number(at(r, 18));
  t.generation = small(at(r, 19));
  return t;
}
template <class T, class Decode>
std::vector<T> rows(const redisReply& reply, Decode decodeRow) {
  auto& list = at(reply, 1);
  require(list.type == REDIS_REPLY_ARRAY);
  std::vector<T> out;
  for (size_t i = 0; i < list.elements; ++i) out.push_back(decodeRow(at(list, i)));
  return out;
}
}  // namespace

RedisStore::RedisStore(const std::string& host, int port, int lease_seconds)
    : host_(host), port_(port), lease_seconds_(lease_seconds) {}

RedisStore::~RedisStore() {
  if (context_) redisFree(context_);
}

void RedisStore::openLocked() {
  if (context_) return;
  timeval timeout{1, 0};
  context_ = redisConnectWithTimeout(host_.c_str(), port_, timeout);
  if (!context_ || context_->err || redisSetTimeout(context_, timeout) != REDIS_OK) {
    if (context_) redisFree(context_);
    context_ = nullptr;
    throw StoreError(Outcome::Unavailable, "Redis connection unavailable");
  }
  try {
    evalLocked({"audit", "", ""});
  } catch (...) {
    if (context_) redisFree(context_);
    context_ = nullptr;
    throw;
  }
}

bool RedisStore::connect(std::string* error) {
  std::lock_guard<std::mutex> lock(mutex_);
  try {
    openLocked();
    return true;
  } catch (const StoreError& e) {
    if (error) *error = e.what();
    return false;
  }
}

RedisStore::Reply RedisStore::call(Args args) {
  std::lock_guard<std::mutex> lock(mutex_);
  openLocked();
  return evalLocked(std::move(args));
}

RedisStore::Reply RedisStore::evalLocked(Args args) {
  const auto op = args.front();
  const bool read = op == "audit" || op == "tasks" || op == "workers" ||
                    op == "events" || op == "get";
  args.insert(args.begin() + 3, to_string(lease_seconds_));
  Args command{"EVAL", transition, "11", "bp:v2:tasks", "bp:v2:pending", "bp:v2:running",
               "bp:v2:workers", "bp:v2:seq", "bp:v2:dirty", "bp:v2:events", "bp:v2:event-seq",
               "bp:v2:counts", "backplane:tasks", "backplane:next_task_id"};
  command.insert(command.end(), args.begin(), args.end());
  std::vector<const char*> argv;
  std::vector<size_t> lengths;
  for (const auto& arg : command) {
    argv.push_back(arg.data());
    lengths.push_back(arg.size());
  }
  Reply reply(static_cast<redisReply*>(redisCommandArgv(
      context_, static_cast<int>(argv.size()), argv.data(), lengths.data())), freeReplyObject);
  if (!reply || reply->type == REDIS_REPLY_ERROR) {
    redisFree(context_);
    context_ = nullptr;
    if (read) throw StoreError(Outcome::Unavailable, "Redis read unavailable");
    throw StoreError(Outcome::Unknown, "outcome unknown: reconcile before retry");
  }
  auto code = str(at(*reply, 0));
  if (code == "invalid") throw StoreError(Outcome::Invalid, "invalid task or transition");
  if (code == "stale" || code == "busy") throw StoreError(Outcome::Stale, code);
  if (code == "capacity") throw StoreError(Outcome::Capacity, "lab limit reached");
  if (code == "missing" && op != "get") throw StoreError(Outcome::Missing, "task not found");
  if (code == "integrity") {
    redisFree(context_);
    context_ = nullptr;  // Re-audit even if the next request touches a different record.
    throw StoreError(Outcome::Integrity, "Redis integrity failure: inspect store");
  }
  require(code == "ok" || (code == "empty" && (op == "lease" || op == "expire")) ||
          (code == "continue" && op == "preempt") || (code == "missing" && op == "get"));
  return reply;
}

bool RedisStore::submitTask(TaskRecord t, std::string* id, std::string*) {
  auto r = call({"submit", "", "", t.name, to_string(t.kind), to_string(t.range_start),
                 to_string(t.range_end), to_string(t.chunk_size), to_string(t.priority),
                 to_string(t.max_attempts)});
  *id = str(at(*r, 1));
  return true;
}
bool RedisStore::leaseTask(const std::string& w, TaskRecord* t) {
  auto r = call({"lease", "", w});
  if (str(at(*r, 0)) == "empty") return false;
  *t = decode(at(*r, 1));
  return true;
}
bool RedisStore::heartbeat(const std::string& id, const std::string& w, uint64_t generation) {
  call({"heartbeat", id, w, to_string(generation)});
  return true;
}
bool RedisStore::checkpoint(const std::string& id, const std::string& w, uint64_t generation, int64_t cursor,
                            int64_t result, int progress) {
  call({"checkpoint", id, w, to_string(generation), to_string(cursor), to_string(result), to_string(progress)});
  return true;
}
bool RedisStore::completeTask(const std::string& id, const std::string& w, uint64_t generation, bool success,
                              int64_t result, const std::string& error) {
  call({success ? "complete" : "fail", id, w, to_string(generation), success ? to_string(result) : error});
  return true;
}
bool RedisStore::preemptIfHigherPriority(const std::string& id, const std::string& w, uint64_t generation, int* p) {
  auto r = call({"preempt", id, w, to_string(generation)});
  if (str(at(*r, 0)) == "continue") return false;
  *p = small(at(*r, 1));
  return true;
}
bool RedisStore::getTask(const std::string& id, TaskRecord* t) {
  auto r = call({"get", id, ""});
  if (str(at(*r, 0)) == "missing") return false;
  *t = decode(at(*r, 1));
  return true;
}
std::vector<TaskRecord> RedisStore::listTasks() {
  auto out = rows<TaskRecord>(*call({"tasks", "", ""}), decode);
  std::sort(out.begin(), out.end(), [](const auto& a, const auto& b) { return a.id < b.id; });
  return out;
}
std::vector<WorkerRecord> RedisStore::listWorkers() {
  auto out = rows<WorkerRecord>(*call({"workers", "", ""}), [](const redisReply& r) {
    return WorkerRecord{str(at(r, 0)), str(at(r, 1)), number(at(r, 2)), static_cast<uint64_t>(small(at(r, 3)))};
  });
  std::sort(out.begin(), out.end(), [](const auto& a, const auto& b) {
    return a.worker_id < b.worker_id;
  });
  return out;
}
std::vector<EventRecord> RedisStore::listEvents(int limit) {
  return rows<EventRecord>(*call({"events", "", "", to_string(limit <= 0 ? 50 : std::min(limit, 200))}),
      [](const redisReply& r) {
        return EventRecord{number(at(r, 0)), number(at(r, 1)), str(at(r, 2)), str(at(r, 3)),
                           str(at(r, 4)), str(at(r, 5))};
      });
}
int RedisStore::requeueStaleTasks() {
  int queued = 0;
  for (int i = 0; i < 16; ++i) {
    auto r = call({"expire", "", ""});
    if (str(at(*r, 0)) == "empty") break;
    queued += small(at(*r, 1));
  }
  return queued;
}
