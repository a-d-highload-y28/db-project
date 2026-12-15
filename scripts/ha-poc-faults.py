#!/usr/bin/env python3
"""Destructive-to-availability tests for a dedicated HA PoC project; never deletes volumes."""
import argparse
import json
import pathlib
import runpy
import subprocess
import time

smoke = runpy.run_path(str(pathlib.Path(__file__).with_name("ha-poc-smoke.py")))
compose, http, wait = (smoke[name] for name in ("compose", "http", "wait"))
statuses, ready, etcd_leader = (smoke[name] for name in ("statuses", "ready", "etcd_leader"))
query, timestamps = (smoke[name] for name in ("query", "timestamps"))


def other(node):
    return "db-b" if node == "db-a" else "db-a"


def daemon(node):
    return node.replace("db-", "ha-")


def state(node):
    return http(node, "/replication/status")[1]


def joined(project):
    primary = ready(project)
    if not primary:
        return None
    states = statuses()
    replica = states[other(primary)]
    if (replica.get("mode") == "FOLLOWER" and replica.get("stopReason") is None
            and replica.get("history", {}).get("durablePosition") == states[primary]["history"]["durablePosition"]):
        return primary
    return None


def snapshot(project, scenario):
    try:
        ownership = etcd_leader(project)
    except OSError as error:
        ownership = str(error)
    print(json.dumps({"scenario": scenario, "ownership": ownership, "states": statuses()}), flush=True)


def faults(project):
    stopped, links = set(), []

    def stop(service, kill=False):
        compose(project, "kill" if kill else "stop", * (["-s", "SIGKILL"] if kill else ["-t", "2"]), service)
        stopped.add(service)

    def start(service):
        compose(project, "start", service)
        stopped.discard(service)

    def detach(service, network):
        container = compose(project, "ps", "-q", service).strip()
        name = f"{project}_{network}"
        subprocess.run(["docker", "network", "disconnect", name, container], check=True, timeout=10)
        links.append((name, container, service))

    def restore():
        while links:
            name, container, service = links.pop()
            subprocess.run(["docker", "network", "connect", "--alias", service, name, container], check=True, timeout=10)

    try:
        leader = wait("initial healthy pair", lambda: joined(project), 120)
        snapshot(project, "baseline")
        # A caught-up follower retains its nonempty WAL and resumes.
        follower = other(leader)
        old_boot = state(follower)["bootId"]
        stop(follower)
        start(follower)
        wait("recovered follower", lambda: joined(project) and state(follower)["bootId"] != old_boot)
        snapshot(project, "replica restart")

        # A failed DB must not keep leadership alive merely because its daemon runs.
        leader = ready(project)
        old_timeline = state(leader)["history"]["activeTimelineId"]
        stop(leader)
        successor = wait("DB failure promotion", lambda: ready(project) == other(leader) and other(leader))
        assert state(successor)["history"]["activeTimelineId"] != old_timeline
        start(leader)
        wait("suffix-free old primary rejoin", lambda: joined(project))
        snapshot(project, "primary DB failure and clean rejoin")

        # Kill, not graceful shutdown: prove the independent DB-local grant deadline.
        leader = ready(project)
        stop(daemon(leader), kill=True)
        wait("dead daemon grant expiry", lambda: state(leader)["mode"] == "FENCED", 15)
        assert http(leader, "/fault_probe", "PUT", {"at": 1, "value": 1})[0] == 503
        wait("lease expiry failover", lambda: ready(project) == other(leader))
        start(daemon(leader))
        wait("daemon restart rejoin", lambda: joined(project))
        snapshot(project, "daemon kill and finite grant expiry")

        # Control-only loss is NOT proof the old DB has stopped writing.
        # The daemon still reaches etcd, but must leave its lease to expire if fencing fails.
        leader = ready(project)
        original_owner = etcd_leader(project)
        detach(daemon(leader), "pair-" + leader[-1])
        detach(daemon(leader), "replication")
        expiry_deadline = time.monotonic() + 15
        while state(leader)["mode"] == "PRIMARY":
            owner = etcd_leader(project)
            assert owner and owner["createRevision"] == original_owner["createRevision"], (
                "Leadership was released before the unreachable DB's grant expired", statuses(), owner)
            assert time.monotonic() < expiry_deadline, statuses()
            time.sleep(0.1)
        assert http(leader, "/fault_probe", "PUT", {"at": 4, "value": 4})[0] == 503
        wait("control-path loss lease expiry promotion", lambda: ready(project) == other(leader))
        restore()
        wait("control-path restoration rejoin", lambda: joined(project))
        snapshot(project, "unreachable control path retains ownership until safe expiry")

        # An internal etcd election is not a TSDB tenure change.
        leader = ready(project)
        before = etcd_leader(project)
        sequence = state(leader)["controlSequence"]
        stop("etcd-1")
        wait("renewal with one member down", lambda: state(leader)["controlSequence"] > sequence + 1, 25)
        assert etcd_leader(project)["timelineId"] == before["timelineId"]
        start("etcd-1")
        snapshot(project, "one etcd member stopped")

        # Losing quorum closes admission. Recovery establishes a new tenure.
        before = etcd_leader(project)["timelineId"]
        stop("etcd-1")
        stop("etcd-2")
        wait("quorum loss fencing", lambda: state(leader)["mode"] == "FENCED", 20)
        assert http(leader, "/fault_probe", "PUT", {"at": 2, "value": 2})[0] == 503
        snapshot(project, "quorum loss")
        start("etcd-1")
        start("etcd-2")
        wait("quorum restored", lambda: ready(project))
        assert etcd_leader(project)["timelineId"] != before
        wait("healthy pair after quorum recovery", lambda: joined(project))

        # Isolate only one daemon's etcd access, keeping its DB and control RPC path alive.
        leader = ready(project)
        detach(daemon(leader), "control-" + leader[-1])
        wait("partitioned daemon fencing", lambda: state(leader)["mode"] == "FENCED", 20)
        wait("partition failover", lambda: ready(project) == other(leader))
        assert http(leader, "/fault_probe", "PUT", {"at": 3, "value": 3})[0] == 503
        restore()
        wait("partition heal compatible rejoin", lambda: joined(project))
        snapshot(project, "daemon etcd isolation")

        # Deliberately abandon a durable suffix; no reliance on a replay/promotion race.
        leader = ready(project)
        follower = other(leader)
        metric = f"divergence_{time.time_ns()}"
        detach(follower, "replication")
        wait("replication disconnected", lambda: state(follower)["stopReason"] is not None, 30)
        shorter = state(follower)["history"]["durablePosition"]["lsn"]
        assert http(leader, f"/{metric}", "PUT", {"at": 90, "value": 90})[0] == 200
        assert http(leader, "/debug/flush", "POST")[0] == 200
        assert state(leader)["history"]["durablePosition"]["lsn"] > shorter
        detach(daemon(leader), "control-" + leader[-1])
        wait("old writer fenced before new writes", lambda: state(leader)["mode"] == "FENCED", 20)
        wait("shorter prefix promotion", lambda: ready(project) == follower)
        assert http(follower, f"/{metric}", "PUT", {"at": 95, "value": 95})[0] == 200
        snapshot(project, "new suffix before restoring links")
        restore()
        wait("old suffix quarantined", lambda: state(leader)["mode"] == "DIVERGED")
        assert http(leader, f"/{metric}/query", "POST", {"from": 0, "to": 100})[0] == 503
        assert timestamps(query(follower, metric)) == [95]  # lost primary-only 90 is explicitly visible
        stop(leader)
        start(leader)
        wait("durable quarantine after restart", lambda: state(leader)["mode"] == "DIVERGED" and state(leader)["history"]["quarantined"])
        assert ready(project) == follower
        snapshot(project, "PASS persisted divergence; healthy primary continues")
    finally:
        restore()
        for service in sorted(stopped):
            compose(project, "start", service)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True, help="Dedicated test project; never a shared deployment")
    faults(parser.parse_args().project)
