"""Force expiry on an owned fixture without waiting for a watchdog."""
from faults import driver, expire, record
from integration import isolated
from model import require, replay


def snapshot(raw):
    return tuple(raw(*query) for query in [
        ("HGETALL", "bp:v2:tasks"), ("HGETALL", "bp:v2:workers"),
        ("ZRANGE", "bp:v2:pending", "0", "-1", "WITHSCORES"),
        ("ZRANGE", "bp:v2:running", "0", "-1", "WITHSCORES"),
        ("MGET", "bp:v2:counts", "bp:v2:seq", "bp:v2:dirty", "bp:v2:event-seq"),
        ("LRANGE", "bp:v2:events", "0", "-1")])


def unchanged(client, raw, commands, reason):
    before = snapshot(raw)
    for command in commands:
        client.run(command, reason)
    require(snapshot(raw) == before, ("unexpected write", commands))


STALE = ["heartbeat", "checkpoint 1", "complete", "preempt", "fail"]
INVALID = "error invalid task or transition"


def reused():
    with isolated() as (p, raw), driver(p) as old, driver(p) as new:
        old.run("submit")
        old.run("lease a")
        old.run("token 0")
        unchanged(old, raw, STALE, "error stale")
        old.run("token 18446744073709551615")
        unchanged(old, raw, STALE, "error stale")
        old.run("token 1")
        expire(raw)
        unchanged(old, raw, STALE, "error stale")
        new.run("expire")
        new.run("lease a")
        require(record(raw)["generation"] == 2, "generation reuse")
        unchanged(old, raw, STALE, "error stale")
        unchanged(new, raw, ["checkpoint 2", "complete", "raw 2 0 0", "raw 3 2 50",
                              "raw 3 1 49", "raw 9223372036854775807 1 100",
                              "raw -9223372036854775808 0 0"], INVALID)
        new.run("checkpoint 1")
        unchanged(new, raw, ["checkpoint 1"], "ok")
        unchanged(new, raw, ["raw 3 0 50", "raw 2 0 0", "raw 4 0 100", "complete"], INVALID)
        new.run("checkpoint 2")
        unchanged(new, raw, ["wrong"], INVALID)
        new.run("complete")
        unchanged(new, raw, STALE, "error stale")
        require(record(raw)["result"] == 2, "result changed")
        new.run("audit")


def replay_after_preemption():
    actions = [("submit", 0), ("lease", "a"), ("checkpoint", 0, "a", 1, 1, 1),
               ("submit", 1), ("preempt", 0, "a", 1), ("lease", "b"), ("lease", "a"),
               ("checkpoint", 0, "a", 2, 1, 1)]
    expected, accepted = replay(2, actions)
    require(accepted == [True] * 7 + [False], accepted)
    with isolated() as (p, raw), driver(p) as low, driver(p) as high:
        low.run("submit")
        low.run("lease a")
        low.run("checkpoint 1")
        high.run("submit 2")
        low.run("preempt")
        high.run("lease b", "ok task-2")
        low.run("lease a", "ok task-1")
        unchanged(low, raw, ["checkpoint 1"], INVALID)
        for i, task in enumerate(expected.tasks):
            t = record(raw, "task-" + str(i + 1))
            require((t["generation"], t["attempts"], t["owner"], t["cursor"], t["result"]) ==
                    (task.generation, task.failures + 1, task.owner, 2 + task.cursor, task.count), t)
        low.run("audit")


def priorities():
    with isolated() as (p, raw), driver(p) as low, driver(p) as other:
        low.run("submit 2")
        low.run("lease a")
        other.run("submit 1")
        other.run("submit 2")
        low.run("checkpoint 1")
        unchanged(low, raw, ["preempt"], "reject")
        other.run("submit 3")
        low.run("preempt")
        unchanged(low, raw, STALE, "error stale")
        for worker, task in [("b", 4), ("c", 3), ("a", 1)]:
            other.run("lease " + worker, "ok task-" + str(task))
        t = record(raw)
        require((t["generation"], t["preemptions"], t["attempts"], t["cursor"])
                == (2, 1, 1, 3), t)
        unchanged(low, raw, STALE, "error stale")
        other.run("audit")
    with isolated() as (p, raw), driver(p) as low, driver(p) as other:
        low.run("submit")
        low.run("lease")
        other.run("submit 2")
        unchanged(low, raw, ["preempt"], "reject")
        low.run("checkpoint 1")
        low.run("checkpoint 2")
        unchanged(low, raw, ["preempt"], "reject")
        low.run("complete")


if __name__ == "__main__":
    reused()
    replay_after_preemption()
    priorities()
