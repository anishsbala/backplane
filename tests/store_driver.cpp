#include "redis_store.h"
#include <iostream>
#include <sstream>

// Persistent connection per process, one reply per line for external fault schedules.
int main(int argc, char** argv) {
  if (argc != 2) return 2;
  RedisStore store("127.0.0.1", std::stoi(argv[1]), 60);
  std::string error, id, line;
  if (!store.connect(&error)) {
    std::cerr << error << '\n';
    return 1;
  }
  TaskRecord task;
  task.name = "two primes";
  task.range_start = 2;
  task.range_end = 3;
  task.chunk_size = 1;
  task.max_attempts = 2;
  std::string worker = "a";
  while (std::getline(std::cin, line)) {
    std::istringstream args(line);
    std::string op;
    args >> op;
    try {
      bool ok = false;
      if (op == "submit") {
        int priority;
        if (args >> priority) task.priority = priority;
        ok = store.submitTask(task, &id, &error);
      } else if (op == "lease") {
        args >> worker;
        ok = store.leaseTask(worker, &task);
        id = ok ? task.id : "";
      } else if (op == "heartbeat") ok = store.heartbeat(id, worker);
      else if (op == "checkpoint") {
        int n;
        if (!(args >> n)) return 2;
        ok = store.checkpoint(id, worker, 2 + n, n, 50 * n);
      } else if (op == "complete") ok = store.completeTask(id, worker, true, 2, "");
      else if (op == "fail") ok = store.completeTask(id, worker, false, 0, "fault");
      else if (op == "preempt") {
        int priority = 0;
        ok = store.preemptIfHigherPriority(id, worker, &priority);
      } else if (op == "expire") ok = store.requeueStaleTasks() > 0;
      else if (op == "audit") {
        store.listTasks();
        store.listWorkers();
        ok = true;
      } else return 2;
      std::cout << (ok ? "ok" : "reject") << " " << id << std::endl;
    } catch (const StoreError& e) {
      std::cout << "error " << e.what() << std::endl;
    }
  }
}
