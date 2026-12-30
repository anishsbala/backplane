"""Own a temporary loopback Redis and compare real store calls with the model."""
import contextlib
import pathlib
import socket
import subprocess as sp
import sys
import tempfile
import time

import model


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return str(s.getsockname()[1])


def stop(p):
    if p.poll() is None:
        p.terminate()
        try:
            p.wait(2)
        except sp.TimeoutExpired:
            p.kill()
            p.wait(2)


@contextlib.contextmanager
def isolated():
    with tempfile.TemporaryDirectory(prefix="bp-") as directory:
        number = port()
        log = pathlib.Path(directory) / "redis.log"
        server = sp.Popen(["redis-server", "--bind", "127.0.0.1", "--port", number,
                           "--dir", directory, "--save", "", "--appendonly", "no",
                           "--maxmemory-policy", "noeviction", "--logfile", str(log)])

        def raw(*args):
            model.require(server.poll() is None, "Redis stopped")
            return sp.check_output(["redis-cli", "-e", "--raw", "-h", "127.0.0.1",
                                    "-p", number, *args], timeout=2, text=True,
                                   stderr=sp.STDOUT).rstrip("\n")

        try:
            for _ in range(100):
                try:
                    info = raw("INFO", "server")
                except sp.CalledProcessError:
                    time.sleep(.03)
                    continue
                model.require(f"process_id:{server.pid}" in info.splitlines(), "foreign Redis")
                model.require(raw("DBSIZE") == "0", "nonempty fixture")
                break
            else:
                raise RuntimeError("Redis startup timed out")
            yield number, raw
        except BaseException:
            if log.exists():
                print(log.read_text(), file=sys.stderr)
            raise
        finally:
            stop(server)


def compare(driver):
    with isolated() as (number, raw):
        child = sp.Popen([driver, number], stdin=sp.PIPE, stdout=sp.PIPE, text=True)
        try:
            state = model.initial(1)
            for action in [("submit", 0), ("lease", "a"), ("heartbeat", 0, "a", 1),
                           ("checkpoint", 0, "a", 1, 1, 1),
                           ("checkpoint", 0, "a", 1, 2, 2), ("complete", 0, "a", 1, 2)]:
                after, ok = model.step(state, action)
                model.check(state, action, after, ok)
                state = after
                print(action, flush=True)
                print(action[0], *action[4:5] if action[0] == "checkpoint" else (),
                      file=child.stdin, flush=True)
                reply, key = child.stdout.readline().split()
                model.require(ok and reply == "ok", action)
                task = state.tasks[0]
                model.require(raw("SMEMBERS", "backplane:tasks") == key, "registry")
                values = raw("HMGET", "backplane:task:" + key, "status", "checkpoint",
                             "result", "worker_id", "lease_expires_at").splitlines()
                model.require(values[:4] == [task.status.upper(), str(2 + task.cursor),
                                             str(task.count), task.owner], values)
                running = task.status == "running"
                model.require(raw("ZRANGE", "backplane:pending", "0", "-1") ==
                              (key if state.pending else ""), "pending")
                model.require(raw("ZRANGE", "backplane:running", "0", "-1") ==
                              (key if running else ""), "running")
                if running:
                    model.require(raw("ZSCORE", "backplane:running", key) == values[4]
                                  and int(values[4]) > 0, "deadline")
            child.stdin.close()
            model.require(child.wait(3) == 0, "driver exit")
        finally:
            stop(child)


if __name__ == "__main__":
    compare(sys.argv[1])
