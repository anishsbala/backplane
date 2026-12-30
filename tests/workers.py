"""Real coordinator, CLI and worker RPC compatibility and timeout schedules."""
import contextlib
import socket
import subprocess as sp
import sys
import time
from pathlib import Path

from faults import lose, record
from integration import isolated, port, stop
from model import require

BUILD = Path(sys.argv[1]).resolve().parent


def invoke(tool, address, *args, code=0, timeout=5):
    reply = sp.run([BUILD / tool, address, *args], capture_output=True, text=True, timeout=timeout)
    require(reply.returncode == code, reply)
    return reply.stdout + reply.stderr


def cli(address, *args, **kwargs):
    return invoke("backplane_client", address, *args, **kwargs)


@contextlib.contextmanager
def coordinator(number, ttl=5):
    address = "127.0.0.1:" + port()
    server = sp.Popen([BUILD / "backplane_server", address, "127.0.0.1", number, str(ttl)])
    try:
        for _ in range(50):
            require(server.poll() is None, "coordinator died")
            reply = sp.run([BUILD / "backplane_client", address, "stats"],
                           capture_output=True, timeout=4)
            if reply.returncode == 0:
                break
            time.sleep(.05)
        else:
            raise RuntimeError("coordinator unavailable")
        yield address, server
    finally:
        stop(server)


def submit(address):
    require("task_id: task-1" in cli(address, "submit", "two", "2", "3", "1", "1"), "submit")


def worker(address, delay="0", code=0):
    return invoke("backplane_worker", address, "a", "--once", "--sleep-ms", delay,
                  code=code, timeout=10)


def protocol():
    with isolated() as (number, raw), coordinator(number) as (address, _):
        for args in [("-1", "2", "1", "1"), ("1", "9223372036854775807", "1", "1"),
                     ("1", "2", "-1", "1"), ("1", "2", "1", "-1"),
                     ("1", "2", "1", "1", "-1"), ("1", "2x", "1", "1")]:
            cli(address, "submit", "bad", *args, code=1)
        require(raw("HLEN", "bp:v2:tasks") == "0", "invalid task accepted")
        submit(address)
        invoke("legacy_probe", address)
        t = record(raw)
        require(t["generation"] == 1 and t["owner"] == "legacy" and t["cursor"] == 2, t)
    with isolated() as (number, raw), coordinator(number, 2) as (address, _):
        submit(address)
        worker(address, "3200")
        t = record(raw)
        require(t["generation"] == 1 and t["status"] == "DONE" and t["result"] == 2, t)
        require("generation:  1" in cli(address, "status", "task-1"), "CLI generation")
        require("no tasks" not in cli(address, "list"), "list unexpectedly empty")


def slow_chunk():
    with isolated() as (number, raw), coordinator(number, 2) as (address, _):
        cli(address, "submit", "slow", "998000001", "1000000000", "1", "2000000")
        child = sp.Popen([BUILD / "backplane_worker", address, "a", "--once", "--sleep-ms", "0"])
        try:
            deadline = time.monotonic() + 40
            first = None
            crossed = False
            while child.poll() is None:
                require(time.monotonic() < deadline, "slow computation timeout")
                t = record(raw)
                if t["status"] == "RUNNING" and t["cursor"] == t["first"]:
                    first = first or t["deadline"]
                    if t["updated"] >= first and t["deadline"] > first:
                        crossed = True
                time.sleep(.1)
            t = record(raw)
            require(child.returncode == 0 and crossed and t["generation"] == 1
                    and t["status"] == "DONE" and t["cursor"] == 1000000001, t)
        finally:
            stop(child)


def dropped():
    for op, expected in [("lease", "RUNNING"), ("checkpoint", "DONE"),
                         ("complete", "DONE"), ("preempt", "RUNNING")]:
        print("worker lost response", op, flush=True)
        with isolated() as (number, raw), lose(number, op, b"continue" if op == "preempt" else b"ok") as proxy:
            with coordinator(proxy, 15) as (address, _):
                submit(address)
                out = worker(address, code=int(expected == "RUNNING"))
                t = record(raw)
                require(t["status"] == expected and t["generation"] == 1, t)
                if op == "lease":
                    require("busy" in worker(address, code=1) and record(raw) == t, out)
                if op == "preempt":
                    require(t["cursor"] == 3 and "preemption" in out, out)
                if op == "checkpoint":
                    require("retry identical" in out and t["result"] == 2, out)
                if op == "complete":
                    require("confirmed completion by lookup" in out, out)


def timeout_and_shutdown():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        start = time.monotonic()
        message = worker("127.0.0.1:" + str(listener.getsockname()[1]), code=1)
        require("status 4" in message and time.monotonic() - start < 4, message)
    with isolated() as (number, raw), coordinator(number, 2) as (address, _):
        submit(address)
        child = sp.Popen([BUILD / "backplane_worker", address, "a", "--sleep-ms", "10000"])
        try:
            for _ in range(100):
                if record(raw)["cursor"] == 3:
                    break
                time.sleep(.03)
            else:
                raise RuntimeError("first checkpoint missing")
            child.terminate()
            require(child.wait(2) == 0 and record(raw)["cursor"] == 3, "shutdown")
        finally:
            stop(child)


if __name__ == "__main__":
    protocol()
    slow_chunk()
    dropped()
    timeout_and_shutdown()
