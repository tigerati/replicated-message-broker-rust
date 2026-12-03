#!/usr/bin/env python3
"""Bounded, reproducible local evaluation. Standard library only.

Build rmb first. Processes and files are owned by a new output directory; this
runner never attaches to or kills an existing broker. Results are measurements,
not a claim of production performance or tolerance of host/power failure.
"""
import argparse
import csv
import hashlib
import json
import math
from pathlib import Path
import platform
import socket
import struct
import subprocess
import time
import zlib

MAX_FRAME = 2 * 1024 * 1024


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def exact(stream, size):
    data = bytearray()
    while len(data) < size:
        chunk = stream.recv(size - len(data))
        if not chunk:
            raise ConnectionError("incomplete response")
        data.extend(chunk)
    return data


def rpc(address, request, timeout=6):
    body = json.dumps(request, separators=(",", ":"), ensure_ascii=False).encode()
    if len(body) > MAX_FRAME:
        raise ValueError("request exceeds frame limit")
    host, port = address.rsplit(":", 1)
    with socket.create_connection((host, int(port)), timeout) as stream:
        stream.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        stream.settimeout(timeout)
        stream.sendall(struct.pack("!I", len(body)) + body)
        size = struct.unpack("!I", exact(stream, 4))[0]
        if not 0 < size <= MAX_FRAME:
            raise ValueError("invalid response size")
        return json.loads(exact(stream, size))


def request(addresses, payload, timeout=20):
    deadline = time.monotonic() + timeout
    targets = list(addresses)
    error = "no leader"
    while time.monotonic() < deadline:
        for address in list(targets):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                response = rpc(address, payload, min(6, remaining))
            except (OSError, ConnectionError) as exc:
                error = str(exc)
                continue
            if response["status"] == "ok":
                return response["data"]
            if response["status"] == "error":
                raise RuntimeError(response["message"])
            if response["status"] == "redirect":
                leader = response.get("leader")
                if leader and leader not in targets:
                    targets.insert(0, leader)
            error = str(response)
        time.sleep(0.05)
    raise TimeoutError(f"request outcome unknown: {error}")


def wait(predicate, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.05)
    raise TimeoutError("condition did not become true")


class Cluster:
    def __init__(self, binary, directory, count):
        self.binary = str(binary)
        self.directory = directory
        directory.mkdir()
        reservations = [socket.socket() for _ in range(count)]
        try:
            for sock in reservations:
                sock.bind(("127.0.0.1", 0))
            self.addresses = [f"127.0.0.1:{s.getsockname()[1]}" for s in reservations]
        finally:
            for sock in reservations:
                sock.close()
        self.nodes = [None] * count
        self.logs = []

    def __enter__(self):
        try:
            for index in range(len(self.nodes)):
                self.start(index)
            request([self.addresses[0]], {"op": "initialize"})
            self.leader()
            # Warm up leadership/read barrier only; no application warm-up rows.
            request(self.addresses, {"op": "fetch", "offset": 0, "limit": 1})
            return self
        except BaseException:
            self.__exit__(None, None, None)
            raise

    def __exit__(self, *_):
        for index in range(len(self.nodes)):
            self.stop(index)
        for log in self.logs:
            log.close()

    def start(self, index):
        if self.nodes[index] is not None:
            raise ValueError("node already running")
        members = ",".join(f"{i+1}={a}" for i, a in enumerate(self.addresses))
        args = [self.binary, "broker", "--id", str(index+1), "--listen", self.addresses[index],
                "--data", str(self.directory / f"node{index+1}"), "--cluster", "evaluation", "--members", members]
        if len(self.nodes) == 1:
            args.append("--standalone")
        log = (self.directory / f"node{index+1}.log").open("a")
        self.logs.append(log)
        self.nodes[index] = subprocess.Popen(args, stdout=log, stderr=log)
        def ready():
            if self.nodes[index].poll() is not None:
                raise RuntimeError(f"node {index+1} exited; inspect its log")
            return self.status(index)
        wait(ready)

    def stop(self, index):
        child = self.nodes[index]
        if child is not None:
            if child.poll() is None:
                child.kill()  # Only the exact child process owned by this runner.
            child.wait(timeout=10)
            self.nodes[index] = None

    def status(self, index):
        if self.nodes[index] is None:
            return None
        try:
            reply = rpc(self.addresses[index], {"op": "status"}, 2)
            return reply.get("data") if reply["status"] == "ok" else None
        except (OSError, ConnectionError):
            return None

    def leader(self):
        def find():
            for index in range(len(self.nodes)):
                status = self.status(index)
                if status and status["state"] == "Leader":
                    return index + 1  # wait() treats zero as not ready
            return None
        return wait(find) - 1

    def applied(self, count):
        return wait(lambda: all((self.status(i) or {}).get("high_watermark") == count
                                for i in range(len(self.nodes))))


def load_events(path, count):
    events = []
    with path.open(newline="") as stream:
        for index, row in enumerate(csv.DictReader(stream)):
            if index == count:
                break
            kind = row["event"].strip()
            if kind not in ("view", "addtocart", "transaction"):
                raise ValueError(f"invalid event on source row {index+2}")
            events.append({"timestamp": int(row["timestamp"]), "visitorid": int(row["visitorid"]),
                           "event": kind, "itemid": int(row["itemid"]),
                           "transactionid": int(row["transactionid"]) if row["transactionid"].strip() else None})
    if len(events) != count:
        raise ValueError(f"CSV contains fewer than {count} rows")
    return events


def publish(cluster, index, payload):
    return request(cluster.addresses, {"op": "publish", "event_id": f"row:{index}", "payload": payload})


def verify(cluster, events):
    offset = 0
    while offset < len(events):
        batch = request(cluster.addresses, {"op": "fetch", "offset": offset, "limit": 64})
        if not batch["records"]:
            raise AssertionError("missing acknowledged records")
        for record in batch["records"]:
            assert record == {"offset": offset, "event_id": f"row:{offset}", "payload": events[offset]}
            offset += 1
    assert offset == len(events)
    assert request(cluster.addresses, {"op": "fetch", "offset": offset, "limit": 64})["records"] == []


def percentile(values, fraction):
    return sorted(values)[max(0, math.ceil(len(values)*fraction)-1)]


def verify_journal(directory, events):
    data = (directory / "messages.wal").read_bytes()
    position = 0
    index = 0
    while position < len(data):
        size, checksum = struct.unpack("!II", data[position:position+8])
        body = data[position+8:position+8+size]
        assert len(body) == size and zlib.crc32(body) == checksum
        record = json.loads(body)
        assert record == {"offset": index, "event_id": f"row:{index}", "payload": events[index]}
        position += 8 + size
        index += 1
    assert index == len(events)
    assert json.loads((directory / "committed.json").read_text()) == len(events)


def consumers(cluster, events):
    results = {}
    for mode in ("storage", "analytics"):
        directory = cluster.directory / mode
        args = [cluster.binary, "consume", "--addr", ",".join(cluster.addresses), "--data", str(directory),
                "--name", mode, "--source", "evaluation", "--mode", mode]
        started = time.perf_counter()
        output = subprocess.run(args, capture_output=True, check=True, timeout=300)
        elapsed = time.perf_counter() - started
        verify_journal(directory, events)
        result = {"initial_lag_offsets": len(events), "final_lag_offsets": 0, "catch_up_seconds": elapsed}
        if mode == "analytics":
            summary = json.loads(output.stdout.splitlines()[-1])
            counts, views = {}, {}
            for event in events:
                counts[event["event"]] = counts.get(event["event"], 0) + 1
                if event["event"] == "view":
                    item = str(event["itemid"])
                    views[item] = views.get(item, 0) + 1
            assert summary["event_counts"] == counts and summary["product_view_counts"] == views
        restarted = time.perf_counter()
        subprocess.run(args, capture_output=True, check=True, timeout=60)
        result["restart_drain_seconds"] = time.perf_counter() - restarted
        verify_journal(directory, events)
        results[mode] = result
    return results


def trial(binary, directory, events, nodes):
    with Cluster(binary, directory, nodes) as cluster:
        latencies = []
        wall_start = time.perf_counter()
        with (directory / "acknowledgments.jsonl").open("w") as trace:
            for index, payload in enumerate(events):
                started = time.perf_counter()
                try:
                    response = publish(cluster, index, payload)
                except Exception as exc:
                    trace.write(json.dumps({"event_id": f"row:{index}", "acknowledged": False,
                                            "outcome": "uncertain", "error": str(exc)}) + "\n")
                    raise
                ms = (time.perf_counter() - started)*1000
                assert response["offset"] == index and response["duplicate"] is False
                latencies.append(ms)
                trace.write(json.dumps({"event_id": f"row:{index}", "offset": index,
                                        "acknowledged": True, "latency_ms": ms}) + "\n")
                if (index+1) % 500 == 0:
                    print(f"{directory.name}: acknowledged {index+1}/{len(events)}", flush=True)
        elapsed = time.perf_counter() - wall_start
        cluster.applied(len(events))
        verify(cluster, events)
        result = {"nodes": nodes, "messages": len(events), "successful_publishes": len(latencies),
                  "uncertain_requests": 0, "publish_seconds": elapsed,
                  "publishes_per_second": len(events)/elapsed,
                  "latency_ms_median": percentile(latencies, .5), "latency_ms_p95": percentile(latencies, .95),
                  "latency_ms_first_100_median": percentile(latencies[:100], .5),
                  "latency_ms_last_100_median": percentile(latencies[-100:], .5),
                  "ordered_payload_verification": True,
                  "consumers": consumers(cluster, events)}
        save(directory / "result.json", result)
        return result


def recovery(binary, directory, events):
    with Cluster(binary, directory, 3) as cluster:
        for index, payload in enumerate(events):
            publish(cluster, index, payload)
        cluster.applied(len(events))
        old = cluster.leader()
        start = time.perf_counter()
        cluster.stop(old)
        response = publish(cluster, len(events), events[0])
        leader_recovery = time.perf_counter() - start
        assert response["offset"] == len(events)
        events = events + [events[0]]
        new = cluster.leader()
        assert new != old
        cluster.start(old)
        cluster.applied(len(events))
        follower = (cluster.leader()+1) % 3
        cluster.stop(follower)
        start = time.perf_counter()
        response = publish(cluster, len(events), events[0])
        follower_write = time.perf_counter() - start
        assert response["offset"] == len(events)
        events = events + [events[0]]
        cluster.start(follower)
        cluster.applied(len(events))
        for index in range(3):
            cluster.stop(index)
        start = time.perf_counter()
        for index in range(3):
            cluster.start(index)
        verify(cluster, events)
        restart = time.perf_counter() - start
        assert publish(cluster, 0, events[0])["offset"] == 0
        result = {"initial_messages": len(events)-2, "verified_messages_after_restart": len(events),
                  "leader_kill_to_successful_publish_seconds": leader_recovery,
                  "follower_down_publish_seconds": follower_write,
                  "full_restart_through_verified_fetch_seconds": restart,
                  "original_leader_id": old+1, "replacement_leader_id": new+1,
                  "retry_preserved_original_offset": True}
        save(directory / "result.json", result)
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("target/release/rmb"))
    parser.add_argument("--csv", type=Path, required=True)
    parser.add_argument("--messages", type=int, default=1000)
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--modes", choices=("standalone", "replicated"), nargs="+", default=["standalone", "replicated"])
    parser.add_argument("--recovery", action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.messages < 1 or args.trials < 1:
        parser.error("messages and trials must be positive")
    binary = args.binary.resolve(strict=True)
    events = load_events(args.csv, args.messages)
    args.output.mkdir(parents=True, exist_ok=False)
    digest = hashlib.sha256()
    with args.csv.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024*1024), b""):
            digest.update(chunk)
    result = {"schema_version": 1, "dataset_file": args.csv.name, "dataset_sha256": digest.hexdigest(),
              "sample_rows": args.messages, "sample_order": "first N data rows, original file order",
              "sample_payload_sha256": hashlib.sha256(json.dumps(events, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
              "platform": platform.platform(), "machine": platform.machine(), "python": platform.python_version(),
              "rustc": subprocess.check_output(["rustc", "--version"], text=True).strip(),
              "source_commit": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
              "source_dirty": bool(subprocess.check_output(["git", "status", "--porcelain"], text=True).strip()),
              "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
              "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
              "method": "single synchronous publisher, fresh directory per trial; no row warmup; monotonic wall time; no consumers during publish timing; nearest-rank percentiles; local host",
              "trials": []}
    save(args.output / "results.json", result)
    # Alternate mode order between trials to reduce a fixed ordering bias.
    for index in range(args.trials):
        modes = args.modes if index % 2 == 0 else list(reversed(args.modes))
        for mode in modes:
            item = trial(binary, args.output / f"{mode}-{index+1}", events, 1 if mode == "standalone" else 3)
            item.update(mode=mode, trial=index+1)
            result["trials"].append(item)
            save(args.output / "results.json", result)
            print(json.dumps(item), flush=True)
    if args.recovery:
        result["recovery"] = recovery(binary, args.output / "recovery", events[:200])
        save(args.output / "results.json", result)
    print(f"Evaluation complete: {args.output / 'results.json'}", flush=True)


if __name__ == "__main__":
    main()
