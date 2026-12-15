#!/usr/bin/env python3
"""Bounded HA acceptance checks; standard library only. Never infer leadership from sleep."""
import argparse
import base64
import json
import os
import subprocess
import time
import urllib.error
import urllib.request

CLUSTER = os.getenv("TSDB_CLUSTER_ID", "10000000-0000-0000-0000-000000000001")
BASES = {
    "db-a": f"http://127.0.0.1:{os.getenv('TSDB_A_HTTP_PORT', '8080')}",
    "db-b": f"http://127.0.0.1:{os.getenv('TSDB_B_HTTP_PORT', '8081')}",
}


def compose(project, *args):
    return subprocess.check_output(
        ["docker", "compose", "-p", project, "-f", "compose.ha.yaml", *args],
        text=True, timeout=90,
    )


def http(node, path, method="GET", body=None):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(BASES[node] + path, data=data, method=method,
                                     headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=3) as response:
            data = response.read()
            return response.status, json.loads(data) if data else None
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def wait(description, predicate, timeout=45):
    deadline, last = time.monotonic() + timeout, None
    while time.monotonic() < deadline:
        try:
            last = predicate()
            if last:
                return last
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            last = str(error)
        time.sleep(0.2)
    raise AssertionError(f"{description}: deadline exceeded; last observation: {last}; states: {statuses()}")


def statuses():
    result = {}
    for node in BASES:
        try:
            result[node] = http(node, "/replication/status")[1]
        except OSError as error:
            result[node] = {"unreachable": str(error)}
    return result


def etcd_leader(project):
    for member in ("etcd-1", "etcd-2", "etcd-3"):
        try:
            output = compose(project, "exec", "-T", member, "etcdctl", "--endpoints=http://127.0.0.1:2379", "--command-timeout=2s",
                             "get", f"/tsdb/{CLUSTER}/leader", "-w", "json")
            kvs = json.loads(output).get("kvs", [])
            if not kvs:
                return None
            value = json.loads(base64.b64decode(kvs[0]["value"]))
            value["createRevision"] = kvs[0]["create_revision"]
            value["lease"] = kvs[0]["lease"]
            return value
        except (subprocess.SubprocessError, ValueError):
            continue
    raise OSError("No reachable etcd member")


def ready(project):
    leader = etcd_leader(project)
    if leader and leader["phase"] == "READY":
        for node in BASES:
            try:
                code, status = http(node, "/replication/status")
            except OSError:
                continue
            if (code == 200 and status["mode"] == "PRIMARY"
                    and status.get("token", {}).get("timelineId") == leader["timelineId"]
                    and status["remainingGrantMillis"] > 0):
                return node
    return None


def query(node, metric):
    code, body = http(node, f"/{metric}/query", "POST", {"from": 0, "to": 100000})
    return body if code == 200 else None


def timestamps(body):
    return sorted(sample["timestamp"] for series in (body or []) for sample in series["samples"])


def smoke(project):
    leader = wait("READY leader", lambda: ready(project), 120)
    follower = next(node for node in BASES if node != leader)
    wait("connected follower", lambda: http(follower, "/replication/status")[1].get("stopReason") is None)
    metric = f"smoke_{time.time_ns()}"
    for at in (10, 20):
        assert http(leader, f"/{metric}", "PUT", {"at": at, "value": float(at)})[0] == 200
    wait("sample replication", lambda: timestamps(query(follower, metric)) == [10, 20])
    assert http(leader, "/debug/flush", "POST")[0] == 200
    assert http(leader, f"/{metric}", "DELETE", {"from": 10, "to": 10})[0] == 200
    wait("flush/delete convergence", lambda: timestamps(query(follower, metric)) == [20])
    states = statuses()
    assert sum(s["mode"] == "PRIMARY" for s in states.values()) == 1, states
    assert http(follower, f"/{metric}", "PUT", {"at": 30, "value": 3.0})[0] == 405
    print(json.dumps({"result": "PASS", "leader": leader, "ownership": etcd_leader(project), "states": states}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--project", default="tsdb-ha-poc")
    smoke(parser.parse_args().project)
