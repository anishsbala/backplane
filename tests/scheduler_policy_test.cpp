#include "scheduler_policy.h"

#include <cstdlib>
#include <iostream>

#define CHECK(expr) do { \
  if (!(expr)) { \
    std::cerr << __FILE__ << ":" << __LINE__ << ": failed: " #expr "\n"; \
    return EXIT_FAILURE; \
  } \
} while (false)

int main() {
  CHECK(scheduler_policy::shouldPreempt(2, 9));
  CHECK(!scheduler_policy::shouldPreempt(9, 2));
  CHECK(!scheduler_policy::shouldPreempt(5, 5));

  CHECK(scheduler_policy::recoveryPercent(1, 1000000, 950001) == 95);
  CHECK(scheduler_policy::recoveryPercent(1, 1000000, 1) == 0);
  CHECK(scheduler_policy::recoveryPercent(1, 1000000, 1000001) == 100);
  CHECK(scheduler_policy::recoveryPercent(10, 5, 10) == 100);

  std::cout << "scheduler policy tests passed\n";
  return 0;
}
