#include "redis_store.h"
#include <iostream>

// One command at a time so the external oracle can inspect Redis between calls.
int main(int argc, char** argv) {
  if (argc != 2) return 2;
  RedisStore store("127.0.0.1", std::stoi(argv[1]), 60);
  std::string error, id, op;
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
  while (std::cin >> op) {
    bool ok = false;
    if (op == "submit") ok = store.submitTask(task, &id, &error);
    else if (op == "lease") ok = store.leaseTask("a", &task) && task.id == id;
    else if (op == "heartbeat") ok = store.heartbeat(id, "a");
    else if (op == "checkpoint") {
      int n;
      if (!(std::cin >> n)) return 2;
      ok = store.checkpoint(id, "a", 2 + n, n, 50 * n);
    } else if (op == "complete") ok = store.completeTask(id, "a", true, 2, "");
    else return 2;
    std::cout << (ok ? "ok" : "reject") << " " << id << std::endl;
  }
}
