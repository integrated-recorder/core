"""Check the Go portion of the v0.2 ledger against an uncached go test -json stream."""
import csv
import json
import os
import sys
from collections import Counter, deque
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LEDGER = ROOT / "docs/v0.2.0/REQUIREMENTS.tsv"


def requirements(source):
    numbers = Counter()
    tests = {}
    module = (ROOT / "go.mod").read_text().splitlines()[0].split()[1]
    for row in csv.DictReader(source, delimiter="\t"):
        key = row["id"]
        group = key.split(".")[0]
        numbers[group] += 1
        if (key != f"{group}.{numbers[group]:02}" or not row["requirement"]
                or row["product"] not in {"YES", "UNKNOWN", "PARTIAL", "NA"}
                or row["integration"] not in {"YES", "UNKNOWN", "PARTIAL", "NA"}
                or row["automation"] not in {"PASS", "OPEN", "NA"}
                or row["external"] not in "- KEY SEC WIT NET NODES PHONE TURN MIG FS".split()
                or not row["evidence"] or None in row):
            raise ValueError(f"Invalid ledger row {key}")
        ref = row["evidence"]
        if ref.startswith("@"):
            continue  # Separate jobs, manual review, or unresolved requirements.
        package, name = ref.split(".", 1)
        folder = "cmd" if package == "control-plane" else "internal"
        tests[key] = (f"{module}/{folder}/{package}", "Test" + name)
    if set(numbers) != {f"M{i}" for i in range(10)}:
        raise ValueError("Missing or unknown milestone")
    return tests


def verify(events, tests):
    required = set(tests.values())
    results = {}
    failed = set()
    logs = {}
    for line in events:
        event = json.loads(line)
        pkg, name, action = event.get("Package"), event.get("Test"), event["Action"]
        if action == "output":
            logs.setdefault(pkg, deque(maxlen=80)).append(event["Output"][:2048])
        if action in {"fail", "build-fail"}:
            failed.add(pkg)
            sys.stderr.writelines(logs.pop(pkg, ()))
        if action in {"pass", "skip", "fail"}:
            if not name or (pkg, name) in required:
                results[pkg, name] = action
            if not name:
                logs.pop(pkg, None)
                print(action, pkg, flush=True)
    missing = [key for key, pair in tests.items()
               if results.get(pair) != "pass" or results.get((pair[0], None)) != "pass"]
    if failed or missing:
        raise ValueError(f"Failed packages {failed}, missing passing Go evidence {missing}")


if __name__ == "__main__":
    with LEDGER.open(encoding="utf-8") as source:
        tests = requirements(source)
    verify(sys.stdin, tests)
    report = f"Go evidence ({len(tests)}) at {os.getenv('GITHUB_SHA', 'local working tree')}\n\n" + ", ".join(tests)
    print(report)
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
            print(report, file=summary)
