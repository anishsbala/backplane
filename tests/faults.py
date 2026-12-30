"""Inject failures at actual Redis command boundaries, never through an RPC hook."""
import contextlib
import json
import model
import time
from pathlib import Path
import socket
import subprocess as sp
import sys
import threading

from integration import isolated, stop, port as free_port
from model import require


def frame(stream):
    line = stream.readline(65537)
    if not line:
        raise EOFError
    require(line.endswith(b"\r\n"), "incomplete RESP header")
    kind, value = line[:1], line[1:-2]
    if kind in (b"+", b"-", b":"):
        return line, value
    require(kind in (b"$", b"*"), "unexpected RESP type")
    n = int(value)
    if n == -1:
        return line, None
    require(0 <= n <= 4194304, "invalid RESP length")
    if kind == b"$":
        body = stream.read(n + 2)
        require(len(body) == n + 2 and body.endswith(b"\r\n"), "incomplete RESP payload")
        return line + body, body[:-2]
    parts = [frame(stream) for _ in range(n)]
    return line + b"".join(w for w, _ in parts), [v for _, v in parts]


@contextlib.contextmanager
def lose(number, target, expected=b"ok"):
    done = threading.Event()
    evidence = []
    errors = []
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        listener.settimeout(.1)

        def serve():
            try:
                while not done.is_set():
                    try:
                        client, _ = listener.accept()
                    except socket.timeout:
                        continue
                    with client, socket.create_connection(("127.0.0.1", int(number)), 3) as upstream:
                        client.settimeout(3)
                        with client.makefile("rb") as requests, upstream.makefile("rb") as responses:
                            while not done.is_set():
                                try:
                                    wire, argv = frame(requests)
                                except EOFError:
                                    break
                                upstream.sendall(wire)
                                reply, result = frame(responses)
                                if argv[0] == b"EVAL" and argv[3 + int(argv[2])] == target.encode():
                                    if evidence and (target in ("checkpoint", "preempt") or
                                                     (target == "lease" and result == [b"busy"])):
                                        client.sendall(reply)
                                        continue
                                    require(result[0] == expected, result)
                                    evidence.append(result)
                                    break  # Discard a complete successful reply.
                                client.sendall(reply)
            except Exception as exc:
                errors.append(repr(exc))

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        try:
            yield str(listener.getsockname()[1])
        finally:
            done.set()
            thread.join(5)
            require(not thread.is_alive() and not errors, errors)
            require(len(evidence) == 1, evidence)


class Driver:
    def __init__(self, port):
        self.p = sp.Popen([sys.argv[1], port], stdin=sp.PIPE, stdout=sp.PIPE, text=True)

    def send(self, command):
        print(command, file=self.p.stdin, flush=True)

    def receive(self):
        reply = self.p.stdout.readline().strip()
        require(reply, "driver died")
        return reply

    def run(self, command, expected="ok"):
        self.send(command)
        reply = self.receive()
        require(reply == expected or reply.startswith(expected + " "), (command, expected, reply))
        return reply


@contextlib.contextmanager
def driver(port):
    client = Driver(port)
    try:
        yield client
        client.p.stdin.close()
        require(client.p.wait(3) == 0, "driver exit")
    finally:
        stop(client.p)


def record(raw, key="task-1"):
    return json.loads(raw("HGET", "bp:v2:tasks", key))


def expire(raw):
    t = record(raw)
    t["deadline"] = int(raw("TIME").splitlines()[0])
    raw("HSET", "bp:v2:tasks", t["id"], json.dumps(t))
    raw("ZADD", "bp:v2:running", str(t["deadline"]), t["id"])


def setup(op, c, port, raw):
    if op != "submit":
        c.run("submit")
    if op not in ("submit", "lease"):
        c.run("lease")
    if op in ("complete", "preempt"):
        c.run("checkpoint 1")
    if op == "complete":
        c.run("checkpoint 2")
    if op == "preempt":
        with driver(port) as other:
            other.run("submit 1000000")
    if op == "expire":
        expire(raw)


def failures():
    for op, status in [("submit", "QUEUED"), ("lease", "RUNNING"), ("heartbeat", "RUNNING"),
                       ("checkpoint", "RUNNING"), ("complete", "DONE"), ("preempt", "QUEUED"),
                       ("expire", "QUEUED"), ("fail", "QUEUED")]:
        print("lost reply and preflight", op, flush=True)
        command = "checkpoint 1" if op == "checkpoint" else op
        with isolated() as (port, raw), lose(port, op) as proxy, driver(proxy) as c:
            setup(op, c, port, raw)
            c.run(command, "error outcome unknown: reconcile before retry")
            c.run("audit")
            t = record(raw)
            require(t["status"] == status and t["cursor"] ==
                    {"complete": 4, "checkpoint": 3, "preempt": 3}.get(op, 2), t)
            require(raw("HLEN", "bp:v2:tasks") == ("2" if op == "preempt" else "1"), op)
        with isolated() as (port, raw), driver(port) as c:
            c.run("audit")
            setup(op, c, port, raw)
            raw("SET", "bp:v2:pending", "wrong-type")
            before = raw("HGETALL", "bp:v2:tasks")
            c.run(command, "error Redis integrity failure: inspect store")
            require(raw("HGETALL", "bp:v2:tasks") == before, "changed on rejection")
            require(raw("EXISTS", "bp:v2:dirty") == "0", "preflight wrote latch")


def grant_race(first):
    with isolated() as (port, raw), driver(port) as a, driver(port) as b:
        a.run("submit")
        b.run("audit")
        if first == "a":
            answers = [a.run("lease a"), b.run("lease b", "reject")]
        elif first == "b":
            granted = b.run("lease b")
            answers = [a.run("lease a", "reject"), granted]
        else:
            a.send("lease a")
            b.send("lease b")
            answers = [a.receive(), b.receive()]
        require(sorted(answers) == ["ok task-1", "reject"], answers)
        a.run("audit")
        winner = "a" if answers[0].startswith("ok") else "b"
        state, outcomes = model.replay(1, [("submit", 0), ("lease", winner),
                                           ("lease", "b" if winner == "a" else "a")])
        require(outcomes == [True, True, False] and state.tasks[0].owner == record(raw)["owner"], answers)
        require(record(raw)["owner"] == ("a" if answers[0].startswith("ok") else "b"), answers)
        raw("HSET", "bp:v2:tasks", "task-1", "{}")
        a.run("audit", "error Redis integrity failure: inspect store")
        a.run("submit", "error Redis integrity failure: inspect store")
        restart = sp.run([sys.argv[1], port], input="", text=True, capture_output=True, timeout=3)
        require(restart.returncode == 1 and "integrity" in restart.stderr, restart)


def races():
    for first in ("a", "b", None):
        grant_race(first)
    with isolated() as (port, raw), driver(port) as c:
        raw("SET", "bp:v2:seq", "999999999993")
        raw("SET", "bp:v2:events", "bad telemetry")
        for priority in [1, 1, 1000000]:
            c.run("submit " + str(priority))
        c.run("submit", "error lab limit")
        for w, i in zip("abc", [3, 1, 2]):
            c.run("lease " + w, f"ok task-{i}")
        c.run("audit")
    with isolated() as (port, raw), driver(port) as c:
        raw("SET", "bp:v2:seq", "999999999997")
        c.run("submit")
        c.run("lease")
        expire(raw)
        c.run("expire")
        require(raw("GET", "bp:v2:seq") == "999999999999", "reserved retry")
        c.run("lease")
        c.run("fail")
        state, outcomes = model.replay(1, [("submit", 0), ("lease", "a"), ("tick",), ("tick",),
                                          ("expire", 0), ("lease", "a"), ("retry", 0, "a", 2)])
        require(all(outcomes) and state.tasks[0].status.upper() == record(raw)["status"] == "FAILED"
                and record(raw)["attempts"] == state.tasks[0].failures, "exhaustion")
    for index in ("pending", "running"):
        with isolated() as (port, raw), driver(port) as c:
            c.run("submit")
            if index == "running":
                c.run("lease")
            raw("ZREMRANGEBYRANK", "bp:v2:" + index, "0", "0")
            c.run("lease" if index == "pending" else "expire", "error Redis integrity failure: inspect store")
            c.run("submit", "error Redis integrity failure: inspect store")
    with isolated() as (port, raw):
        raw("SADD", "backplane:tasks", "legacy")
        restart = sp.run([sys.argv[1], port], input="", text=True, capture_output=True, timeout=3)
        require(restart.returncode == 1 and "integrity" in restart.stderr, restart)
        require(raw("DBSIZE") == "1", "legacy state changed")
    with isolated() as (port, raw), driver(port) as c:
        # Deny the first queue write after HSET on this disposable instance.
        c.run("audit")
        raw("ACL", "SETUSER", "default", "-zadd")
        c.run("submit", "error Redis integrity failure: inspect store")
        require(raw("GET", "bp:v2:dirty") == "task-1" and record(raw)["status"] == "QUEUED"
                and raw("ZCARD", "bp:v2:pending") == "0", "partial boundary not reached")
        c.run("submit", "error Redis integrity failure: inspect store")
        c.run("lease", "error Redis integrity failure: inspect store")
        require(raw("HLEN", "bp:v2:tasks") == "1", "latch failed")


def rpc_errors():
    build = Path(sys.argv[1]).resolve().parent
    with isolated() as (port, raw):
        address = "127.0.0.1:" + free_port()
        server = sp.Popen([build / "backplane_server", address, "127.0.0.1", port])

        def cli(*args):
            return sp.run([build / "backplane_client", address, *args], capture_output=True,
                          timeout=4, text=True)

        try:
            for _ in range(50):
                require(server.poll() is None, "coordinator stopped")
                if cli("stats").returncode == 0:
                    break
                time.sleep(.05)
            else:
                raise RuntimeError("coordinator unavailable")
            missing = cli("status", "task-1")
            require(missing.returncode == 1 and "not found" in missing.stdout, missing)
            raw("SET", "bp:v2:pending", "wrong-type")
            for args in (("status", "task-1"), ("stats",), ("list",),
                         ("submit", "failure", "2", "3", "1", "1")):
                reply = cli(*args)
                require(reply.returncode == 1 and "integrity failure" in reply.stdout, reply)
            require(raw("DBSIZE") == "1", "failed RPC wrote data")
        finally:
            stop(server)


if __name__ == "__main__":
    rpc_errors()
    races()
    failures()
