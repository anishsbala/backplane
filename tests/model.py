"""BP-03 bounded executable specification. No Redis or production dependencies."""
import argparse
import json
import platform
import time
from collections import deque
from pathlib import Path
from typing import NamedTuple

PRIORITY = (0, 1, 0)
WORKERS = ("a", "b")
PREFIX = (0, 1, 2)
TTL = 2
LIMIT = 2
MUTATIONS = ("heartbeat", "checkpoint", "complete", "retry", "preempt")


class Task(NamedTuple):
    status: str = "new"
    owner: str = ""
    generation: int = 0
    deadline: int = 0
    failures: int = 0
    cursor: int = 0
    count: int = 0
    grant_cursor: int = 0


class State(NamedTuple):
    now: int
    tasks: tuple
    pending: tuple = ()


def initial(n):
    return State(0, (Task(),) * n)


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def head(s):
    return max(s.pending, key=PRIORITY.__getitem__, default=None)


def messages(s):
    yield ("tick",)
    for w in WORKERS:
        yield ("lease", w)
    for i, t in enumerate(s.tasks):
        if t.status == "new":
            yield ("submit", i)
            continue
        if t.status == "running":
            yield ("expire", i)
        # Include delayed messages after release, worker reuse, and token zero.
        for w in WORKERS:
            for g in range(t.generation + 1):
                for op in MUTATIONS:
                    if op == "checkpoint":
                        for c, v in enumerate(PREFIX):
                            yield (op, i, w, g, c, v)
                        yield (op, i, w, g, 1, 0)
                    elif op == "complete":
                        for v in (1, 2):
                            yield (op, i, w, g, v)
                    else:
                        yield (op, i, w, g)


def step(s, a, mutant=False):
    op = a[0]
    if op == "tick":
        return s._replace(now=s.now + 1), True
    q = s.pending
    if op == "lease":
        w = a[1]
        i = head(s)
        if i is None or any(t.owner == w for t in s.tasks):
            return s, False
        t = s.tasks[i]
        q = tuple(j for j in q if j != i)
        u = t._replace(status="running", owner=w, grant_cursor=t.cursor,
                       generation=t.generation + 1, deadline=s.now + TTL)
    else:
        i = a[1]
        t = s.tasks[i]
        if op == "submit":
            if t.status != "new":
                return s, False
            u = t._replace(status="queued")
            q += (i,)
        else:
            if t.status != "running":
                return s, False
            if op == "expire":
                if s.now < t.deadline:
                    return s, False
            else:
                w, g = a[2:4]
                if (w != t.owner or s.now >= t.deadline or g <= 0
                        or (not mutant and g != t.generation)):
                    return s, False
            if op == "heartbeat":
                u = t._replace(deadline=s.now + TTL)
            elif op == "checkpoint":
                c, v = a[4:]
                if (c == t.grant_cursor or c not in (t.cursor, t.cursor + 1)
                        or c >= len(PREFIX) or v != PREFIX[c]):
                    return s, False
                u = t._replace(cursor=c, count=v)
            elif op == "complete":
                if t.cursor != len(PREFIX) - 1 or a[4] != t.count:
                    return s, False
                u = t._replace(status="done", owner="", deadline=0)
            elif op in ("retry", "expire", "preempt"):
                if op == "preempt":
                    if (not q or PRIORITY[head(s)] <= PRIORITY[i]
                            or not t.grant_cursor < t.cursor < len(PREFIX) - 1):
                        return s, False
                failures = t.failures + int(op != "preempt")
                status = "failed" if failures == LIMIT else "queued"
                u = t._replace(status=status, owner="", deadline=0,
                               failures=failures)
                if status == "queued":
                    q += (i,)
            else:
                raise ValueError("unknown operation")
    return State(s.now, s.tasks[:i] + (u,) + s.tasks[i + 1:], q), True


def check(before, a, after, accepted):
    if not accepted:
        require(after == before, "rejection changed state")
        return
    if a[0] in MUTATIONS:
        t = before.tasks[a[1]]
        require(t.status == "running" and before.now < t.deadline
                and (t.owner, t.generation) == tuple(a[2:4]),
                "stale worker accepted")
        if a[0] == "preempt":
            require(t.cursor > t.grant_cursor and t.cursor < len(PREFIX) - 1
                    and any(PRIORITY[j] > PRIORITY[a[1]] for j in before.pending),
                    "invalid preemption")
    expected = {i for i, t in enumerate(after.tasks) if t.status == "queued"}
    require(len(after.pending) == len(expected)
            and set(after.pending) == expected, "queue membership")
    owners = set()
    for i, (old, t) in enumerate(zip(before.tasks, after.tasks)):
        require(t.status in ("new", "queued", "running", "done", "failed"),
                "unknown state")
        if old.status in ("done", "failed"):
            require(t == old, "terminal mutation")
        if t.status == "running":
            require(t.owner in WORKERS and t.owner not in owners
                    and t.deadline > 0 and t.generation > 0, "ownership")
            owners.add(t.owner)
        else:
            require(not t.owner and not t.deadline, "orphan authority")
        grant = old.status == "queued" and t.status == "running"
        require(t.generation == old.generation + int(grant), "generation")
        if grant:
            require(i == sorted(before.pending,
                                key=lambda j: -PRIORITY[j])[0], "priority/FIFO")
            require(t.grant_cursor == old.cursor, "grant cursor")
        charged = a[0] in ("retry", "expire") and a[1] == i
        require(t.failures == old.failures + int(charged)
                and t.failures <= LIMIT
                and (t.status == "failed") == (t.failures == LIMIT), "budget")
        require(old.cursor <= t.cursor <= min(old.cursor + 1, len(PREFIX) - 1)
                and t.count == PREFIX[t.cursor], "prefix")
        if t.status == "done":
            require(t.cursor == len(PREFIX) - 1, "premature completion")


def snapshot(s):
    return dict(now=s.now, tasks=[t._asdict() for t in s.tasks],
                pending=list(s.pending))


def replay(n, trace, mutant=False, steps=None):
    s = initial(n)
    outcomes = []
    for a in trace:
        u, ok = step(s, a, mutant)
        if steps is not None:
            steps.append(dict(before=snapshot(s), action=list(a),
                              accepted=ok, after=snapshot(u)))
        check(s, a, u, ok)
        outcomes.append(ok)
        s = u
    return s, outcomes


def fixtures():
    grant = [("submit", 0), ("lease", "a")]
    cp = ("checkpoint", 0, "a", 1, 1, 1)
    end = ("checkpoint", 0, "a", 1, 2, 2)
    done = ("complete", 0, "a", 1, 2)
    s, ok = replay(1, grant + [done, end, cp, cp,
                               ("checkpoint", 0, "a", 1, 1, 0),
                               ("checkpoint", 0, "a", 1, 0, 0), end,
                               ("complete", 0, "a", 1, 1), done, done])
    require(ok == [True, True, False, False, True, True, False, False,
                   True, False, True, False] and s.tasks[0].status == "done",
            "checkpoint/terminal fixture")
    s, ok = replay(1, grant + [("tick",), ("tick",),
                               ("heartbeat", 0, "a", 1), ("expire", 0),
                               ("lease", "a"), cp, ("retry", 0, "a", 2)])
    require(ok == [True] * 4 + [False, True, True, False, True]
            and s.tasks[0].status == "failed", "expiry/reuse fixture")
    pre = ("preempt", 0, "a", 1)
    s, ok = replay(3, grant + [cp, ("submit", 2), pre, ("submit", 1), pre,
                               ("lease", "b"), ("lease", "a")])
    require(ok == [True] * 4 + [False] + [True] * 4
            and s.tasks[1].owner == "b" and s.tasks[2].owner == "a"
            and s.pending == (0,) and s.tasks[0].cursor == 1
            and s.tasks[0].failures == 0, "preemption/FIFO fixture")
    _, ok = replay(2, grant + [("submit", 1), pre, cp, end, pre])
    require(ok == [True] * 3 + [False, True, True, False], "chunk boundary")
    _, ok = replay(2, grant + [cp, ("retry", 0, "a", 1), ("lease", "a"),
                               ("submit", 1), ("checkpoint", 0, "a", 2, 1, 1),
                               ("preempt", 0, "a", 2)])
    require(ok == [True] * 6 + [False, False], "previous grant progress")
    try:
        check(initial(1), ("submit", 0), State(0, (Task(),), (0,)), True)
    except ValueError as exc:
        require(str(exc) == "queue membership", "unexpected oracle error")
    else:
        raise ValueError("oracle missed invalid membership")


def explore(n, depth, limit, mutant=False):
    start = time.monotonic()
    root = initial(n)
    queue = deque([(root, ())])
    seen = {root}
    edges = 0

    def report(status, trace=(), error=None):
        steps = []
        if trace:
            try:
                replay(n, trace, mutant, steps)
            except ValueError as exc:
                require(str(exc) == error, "non-reproducible failure")
        return dict(tasks=n, depth=depth, limit=limit, mutant=mutant,
                    status=status, states=len(seen), transitions=edges,
                    seconds=round(time.monotonic() - start, 6),
                    trace=trace, steps=steps, error=error)

    while queue:
        s, path = queue.popleft()
        if len(path) == depth:
            continue
        for a in messages(s):
            edges += 1
            try:
                u, ok = step(s, a, mutant)
                check(s, a, u, ok)
            except ValueError as exc:
                return report("counterexample", path + (a,), str(exc))
            if u not in seen:
                if len(seen) >= limit:
                    return report("truncated/unknown")
                seen.add(u)
                queue.append((u, path + (a,)))
    return report("exhausted-within-depth")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--depth", type=int, default=6)
    parser.add_argument("--limit", type=int, default=50000)
    parser.add_argument("--replay", type=Path)
    args = parser.parse_args()
    if args.depth < 0 or args.limit < 1:
        parser.error("depth must be nonnegative and limit positive")
    if args.replay:
        receipt = json.loads(args.replay.read_text(encoding="utf-8-sig"))
        bad = receipt["negative_control"]
        _, outcomes = replay(bad["tasks"], bad["trace"])
        require(not outcomes[-1], "safe model accepted stale message")
        steps = []
        try:
            replay(bad["tasks"], bad["trace"], True, steps)
        except ValueError as exc:
            require(str(exc) == bad["error"] == "stale worker accepted"
                    and steps == bad["steps"], "unexpected replay failure")
            print("Reproduced stale acceptance. Safe model rejected it.")
            return 0
        raise ValueError("mutant survived replay")
    fixtures()
    bad = explore(1, 5, 50000, True)
    runs = [explore(n, args.depth, args.limit) for n in range(1, 4)]
    print(json.dumps(dict(schema=1, python=platform.python_version(),
                          algorithm="deterministic breadth-first",
                          priorities=PRIORITY, workers=WORKERS, ttl=TTL,
                          failures=LIMIT, prefix=PREFIX, fixtures="passed",
                          negative_control=bad, runs=runs), indent=2))
    require(bad["error"] == "stale worker accepted" and len(bad["trace"]) == 5,
            "missing shortest mutant witness")
    require(not replay(1, bad["trace"])[1][-1], "safe model accepted witness")
    return int(any(r["status"] != "exhausted-within-depth" for r in runs))


if __name__ == "__main__":
    raise SystemExit(main())
