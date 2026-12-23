#!/usr/bin/env python3
"""Read Linux NFS mount counters and time the production engine readiness barrier."""
import hashlib
import json
import pathlib
import re
import sys
import time
import urllib.error
import urllib.request


def stats(mountpoint):
    text = sys.stdin.read()
    blocks = re.split(r"(?=^device )", text, flags=re.MULTILINE)
    for block in blocks:
        header = block.splitlines()[0] if block else ""
        match = re.search(r" mounted on (.*?) with fstype (\S+)", header)
        if not match or match.group(1) != mountpoint or match.group(2) not in ("nfs", "nfs4"):
            continue
        operations = {}
        for name, count in re.findall(r"^\s*([A-Z][A-Z0-9_]*):\s+(\d+)\s+", block, re.MULTILINE):
            operations[name] = int(count)
        if not operations or "GETATTR" not in operations:
            raise SystemExit("NFS per-operation counters unavailable")
        print(json.dumps(operations, sort_keys=True))
        return
    raise SystemExit("NFS mount missing from host mountstats: " + mountpoint)


def delta(before, after):
    with open(before) as f:
        first = json.load(f)
    with open(after) as f:
        last = json.load(f)
    result = {key: last.get(key, 0) - first.get(key, 0) for key in first.keys() | last.keys()}
    if any(value < 0 for value in result.values()):
        raise SystemExit("NFS counters reset during measurement")
    print(json.dumps({"nfs_calls": sum(result.values()), "operations": result}, sort_keys=True))


def metadata(root):
    root = pathlib.Path(root)
    digest = hashlib.sha256()
    count = 0
    for directory in sorted(root.iterdir()):
        if not re.fullmatch(r"[0-9a-f]{32}", directory.name):
            continue
        paths = ["recording.json"] + [f"tracks/main/{n:08d}.m4s" for n in range(256)]
        for relative in paths:
            path = directory / relative
            digest.update(str(path.relative_to(root)).encode())
            digest.update(path.read_bytes())
        count += 1
    if count != 128:
        raise SystemExit("Fixture recording count changed: " + str(count))
    print(json.dumps({"recordings": count, "media_objects": count * 256, "sha256": digest.hexdigest()}, sort_keys=True))


def wait(port, started, limit, container):
    # Runtime Host starts serving /healthz only after the Recorder Engine has
    # passed its authenticated readiness check and Control has started.
    started, limit = float(started), float(limit)
    url = "http://127.0.0.1:" + str(int(port)) + "/healthz"
    while time.monotonic() - started < limit:
        try:
            with urllib.request.urlopen(url, timeout=1) as response:
                if response.status == 200 and json.load(response).get("status") == "ok":
                    print(json.dumps({"container": container, "engine_and_host_ready_seconds":
                                      round(time.monotonic() - started, 3)}))
                    return
        except (OSError, ValueError, urllib.error.URLError):
            pass
        time.sleep(0.2)
    print(json.dumps({"container": container, "ready": False, "limit_seconds": limit}))
    raise SystemExit(1)


if __name__ == "__main__":
    command, *args = sys.argv[1:]
    if command == "stats":
        stats(*args)
    elif command == "delta":
        delta(*args)
    elif command == "metadata":
        metadata(*args)
    elif command == "wait":
        wait(*args)
    else:
        raise SystemExit("Unknown command")
