# BP-00 · Scheduler contract and baseline

[Tracking issue](https://github.com/anishsbala/backplane/issues/1) · [Execution ledger](gates.json)

## Evidence at e7db4c08e084dcffe5b4d17a27b402fca1043ab0

A clean linked worktree tracks the program separately from the original checkout. Remote main alone was advertised. No prior issues or PRs appeared in the all-state searches. Preserve MIT and v0.1.0. The 41 non-merge commits have 41 distinct stable patch IDs (git log -p --no-merges piped to git patch-id --stable). This measures patches, without rating historical substance. The local README backup bcb31495d19820cf70e751201feae0aa17468b31 (author timestamp 2026-01-27T21:40:00-05:00) is already reachable. No pilot delta or recovery proposed. The 210 estimate does not govern scope.

Docker Engine 29.4.0, existing Ubuntu 24.04 build image sha256:1ef34fe433738d9910cdf4926139db1250adbf5c612bee5462494d339a3144b6, GCC 13.3, CMake/CTest 3.28.3, gRPC 1.51.1, protobuf 3.21.12, hiredis 1.2.0. Run the PowerShell command in gates.json from this revision with the image available. Fresh Debug and Release builds succeeded, each discovering and passing scheduler_policy_test once. Its seven assertions can disappear under NDEBUG. Baseline CI runs Release and a separate Compose benchmark. All five demo scripts request volume deletion. We deferred integration until isolation and an independent oracle exist. The 38/40 checkpoint scenario supplies no measured recomputation count.

## Source and verification plan

Each row describes base behavior and the required test. Gates depend on every preceding row in ledger order. Start with BP-03 negative controls, raw Redis inspection and bounded schedules. End with BP-06 candidate CI and whole-diff review.

| Source | Observation | Required evidence |
|---|---|---|
| src/redis_store.cpp submitTask, leaseTask, enqueueLocked | Separate INCR, tasks set, task hash, pending and running sorted sets under a process mutex. Floating priority score subtracts queue_seq. | BP-01 competing connections, malformed keys, lost replies, extreme FIFO sequence |
| heartbeat, checkpoint, completeTask, preemptIfHigherPriority, requeueStaleTasks | Separate record and index changes. RUNNING plus worker ID authorizes writes. Expiry uses host seconds and a two-second watchdog. | BP-01 partial failure detection, BP-02 expiry equality, reused identity and preempted completion |
| proto/backplane.proto, src/server.cpp, src/client.cpp, dashboard/server.js | SubmitTask, LeaseTask, Heartbeat, Checkpoint, CompleteTask, MaybePreempt and RequeueStale mutate state. GetTask, ListTasks, ListWorkers, ListEvents and Stats can mask backend errors. ClearTasks can delete the namespace via CLI or HTTP. | BP-01 typed failures, BP-02 mixed versions, BP-05 remove default clear and restrict published ports |
| src/worker.cpp, include/scheduler_policy.h | Insecure RPC without deadlines, one-second idle retry, heartbeat before chunk, ambiguous preempt can look negative. Inclusive arithmetic and percentage multiplication can overflow. | BP-02 slow chunk, timeout, range and replay boundaries |
| docker-compose.yml, scripts/run_recovery_benchmark.sh | Redis 7-alpine without explicit fsync policy. All three published ports bind broadly. | BP-04 independent sieve, real kills, persisted restart, BP-05 repeated comparable workloads |

## ADR 1 · Target semantics, pending implementation

One coordinator and one dedicated Redis serve trusted PRIME_COUNT workers. Use bounded Lua transitions to isolate decisions across connections. Preflight types, arithmetic, payloads and memberships before writes. Leave a persistent dirty marker across unexpected partial writes and stop mutations until consistency is established. Audit on startup and reconnect. Never assume rollback. Task registry, canonical records, pending/running indexes, worker ownership and counters are critical. Worker last-seen and capped events (including next_event_id) are diagnostic. List views may span instants.

QUEUED belongs only to pending. Grant removes it and installs RUNNING with one worker, a fresh exact generation and a matching running deadline. Use Redis time and reject at or after expiry. Keep priority separate from exact FIFO insertion order. Failure or expiry consumes retry budget and appends to queue tail or yields FAILED. A strictly higher waiting priority permits cooperative requeue at a committed chunk boundary without charging failure. Endless higher priorities may starve work. Terminal records have neither membership.

Persist next cursor and cumulative count together. Require exactly the next chunk capped at inclusive end plus one, or identical replay within a live lease. DONE requires the final stored prefix and matching result. Trust computation, independently check outputs in tests. Bound I/O and stop on uncertain lease authority. Report ambiguous submit without automatic retry, reconcile grants by worker before more work and inspect terminal state after lost replies. Duplicate computation remains possible.

## ADR 2 · Upgrade and failure boundary

Preserve field numbers and add version and fence fields. Reject missing worker authority. Stop submissions, drain or retain old tasks on the old version, stop all workers and coordinator, preserve the old store offline, then provision a fresh isolated store and start matching coordinator and workers. Never mix versions or import records automatically. Rollback requires stopping the new fleet and keeping its data separate. Never revive workers across reset or restore.

Target noeviction and AOF appendfsync always on a dedicated persistent volume. Verify settings before tests. Distinguish worker loss, coordinator loss and Redis process restart with intact storage. Assume reliable filesystem sync and stable wall time. Exclude rollback, eviction, corruption, power loss, HA and untrusted clients. No external exactly-once guarantee.

## Base interface inventory

Dashboard GET /api/state reads the coordinator. POST /api/tasks and /api/demo submit work, /api/requeue requests expiry processing and /api/clear exposes the destructive RPC. Compose publishes dashboard 8080, coordinator 50051 and Redis 6379 with no named Redis volume or explicit AOF configuration.

Under backplane: the tasks and workers sets reference task:<id> and worker:<id> hashes. The pending sorted set uses a double score of priority * 1e9 minus sequence. The running sorted set uses host epoch seconds (int64 in records). next_task_id, queue_seq and next_event_id are signed Redis INCR string counters. Failed sequence allocation falls back to zero. The events list retains up to 200 entries when trim succeeds. Separate hash and projection writes can diverge on error.

## BP-03 · Verification

Install the native packages listed in CI plus Python 3.9+, redis-server and redis-cli. Use CMake/CTest 3.21+ for JUnit. Build Debug and Release separately with BUILD_TESTING=ON and run python3 tests/verify.py BUILD_DIR for each. The guard checks exact discovery, individual execution and the intentional 94 versus 95 mutant. The unit test checks remain active under NDEBUG. The application image excludes test-only binaries.

Run python3 tests/model.py and python3 tests/model.py --replay tests/stale.json. Deterministic breadth-first search enumerates messages through six operations with a 50,000-state cap per task count. Depth and cap are configurable. The model abstracts two unit chunks (2 and 3), two workers, two failures, two logical ticks per lease and FIFO within priority. A disabled generation comparison accepts a stale heartbeat after submit, grant, failed attempt and regrant to the same ID. The checked-in shortest witness includes before and after states. The three bounded searches visited 120, 451 and 1,278 states. These results cover neither unbounded schedules nor the Redis implementation.

The live comparison starts a fresh loopback Redis, verifies process identity, then checks a six-operation legal trace against raw records and indexes. Store failures and stale messages require separate regression tests in subsequent gates. The temporary Redis uses no persistence. CI retains the legacy worker-exit smoke on a fresh hosted runner with ports removed. Its literal recomputation value has no evidentiary weight.

## BP-01 · Redis transition boundary

The C++ store embeds src/transition.lua. Each submit, grant, heartbeat, checkpoint, success, failure, preemption and single expiry is one binary-safe EVAL with explicit keys. EVAL avoids cache dependencies. No blind re-execution follows transport loss. The mutex protects the hiredis socket. Redis serializes decisions across connections. The watchdog processes at most 16 expiries per call ordered by deadline then task ID, with each expiry independently committed. A later error can leave earlier expiries committed. Stats reads tasks and workers at separate instants, as does the dashboard across its RPCs.

Use a new dedicated database. Startup rejects the old task registry or task counter and never deletes them. ClearTasks is disabled. Under bp:v2 the tasks hash is both registry and canonical JSON record store. No individual removal is supported. IDs follow the hash length plus one. Retain up to 1,024 tasks and 256 distinct workers per lab. Use a fresh store after quiescence when full. The workers hash owns current assignments. running maps task IDs to Redis epoch seconds. pending sorts by negative priority and then a 12-digit zero-padded queue entry sequence followed by task ID. Retry and preemption append at the tail. seq is bounded by 999999999999. counts records expected cardinalities and reserves one position per unused retry. This leaves room to recover after exhaustion. A discretionary preemption can return capacity at the limit. Events and their counter are best effort. ListEvents can fail independently.

Preflight checks types, touched records and memberships, sizes and counter bounds. Startup, reconnection and list audit traverse the bounded lab and verify both directions. No task scan on normal grants or progress updates. External mutations are unsupported. Compensating corruption that preserves counts may only surface on audit or access. A failed audit forces re-audit. Redis scripts provide isolation without rollback. A dirty key spans authoritative writes. Unexpected faults after the marker leave the store fenced. Preserve the failed store offline, stop all processes and investigate the record and indexes before any recovery. There is no automated repair. Never clear the marker as a substitute for verification.

Connection and command socket timeouts are one second. Empty, missing, invalid, stale/busy, capacity, unavailable, data loss and unknown are distinct. An uncertain submit requires manual list inspection by task attributes. Names are not unique. Do not automatically resubmit. A lost grant retains the worker assignment until release or expiry. After a lost terminal response, read the task before any further action.

At 049b6e7, a wrong-type pending key made submit log an enqueue failure and still return ok task-1. The regression now expects an integrity error and unchanged records. tests/faults.py also verifies lost successful replies across eight operations, partial writes by denying ZADD in a fresh process, reconnect, competing grants and retry accounting. See the [Redis script execution model](https://redis.io/docs/latest/develop/programmability/eval-intro/).
