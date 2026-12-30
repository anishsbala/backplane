"""Smoke the real dashboard HTTP to gRPC boundary in a network-isolated lab."""
import json
import sys
import time
import urllib.error
import urllib.request

from workers import cli, coordinator, isolated, require, worker


def request(url, payload=None):
    body = json.dumps(payload).encode() if payload else None
    req = urllib.request.Request(url, body, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=4) as response:
        return json.load(response)


def run():
    with isolated() as (number, raw), coordinator(number) as (address, _):
        print(address, flush=True)
        url = "http://127.0.0.1:" + sys.argv[2] + "/api/"
        for _ in range(150):
            try:
                state = request(url + "state")
                break
            except urllib.error.URLError:
                time.sleep(.2)
        else:
            raise RuntimeError("dashboard startup timeout")
        require(not state["tasks"], "unexpected tasks")
        result = request(url + "tasks", {"name": "two", "range_start": 2, "range_end": 3,
                                         "chunk_size": 1, "priority": 3})
        require(result["ok"] and result["task_id"] == "task-1", result)
        worker(address)
        state = request(url + "state")
        task = state["tasks"][0]
        require(task["status"] == "DONE" and int(task["generation"]) == 1
                and int(task["result"]) == 2 and state["stats"]["done_tasks"] == 1, state)
        require("generation:  1" in cli(address, "status", "task-1"), task)
        raw("SET", "bp:v2:pending", "wrong-type")
        try:
            request(url + "state")
        except urllib.error.HTTPError as e:
            require(e.code == 502 and b"integrity" in e.read(), e)
        else:
            raise RuntimeError("backend error masked")
        print("HTTP submission, generation, result, CLI and backend failure verified")


if __name__ == "__main__":
    run()
