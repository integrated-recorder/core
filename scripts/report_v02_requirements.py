"""Resolve requirement evidence from two completed GitHub push runs at local HEAD."""
import csv
import json
import subprocess
import sys
from collections import Counter

from check_v02_requirements import LEDGER, ROOT

REPO = "integrated-recorder/core"
BRANCH = "feat/v0.2-m0-foundation"
FAST = "Fast Go checks"
FRONT = "Frontend checks"
BROWSER = "Same-host replica playback and restore"
MOBILE = "Mobile WebKit replica receiver"
MIGRATION = "RC12 install and v0.2 candidate upgrade"
NFS = "NFSv4 archive on an isolated runner"
PEERS = "Direct and relayed peers in isolated Docker networks"
CI = {FAST, FRONT, BROWSER, MOBILE, "Fast Go race", "Production process E2E"}
DOCKER = {MIGRATION, PEERS, NFS}
REQUIRED_STEPS = {
    FAST: {"Local writer dependency boundaries", "Test and verify v0.2 Go requirements",
           "Bounded protocol fuzzing", "Discovery and witness process recovery", "Vet", "Build"},
    FRONT: {"Test", "Typecheck", "Lint", "Build", "Cross-language identity protocol vector",
            "Cross-language discovery protocol vector", "Cross-language archive snapshot vector",
            "Cross-language recovery key vector"},
    BROWSER: {"Chrome replica lifecycle", "Chrome replica lifecycle over loopback TURN only",
              "Chrome capture, recipient rekey verification and ownership transfer",
              "Chrome Passkey recovery and node revocation", "Chrome cross-identity playback"},
    MOBILE: {"Chrome source and mobile WebKit receiver lifecycle"},
    MIGRATION: {"Check deployment templates and Recorder credentials against local coturn",
                "Install and reopen the exact development SHA on the disposable runner",
                "Install published RC12 and upgrade to exact v0.2 development image",
                "Retry ciphertext transfer and plaintext restore after kernel ENOSPC on a private tmpfs",
                "Reopen a separate tmpfs archive as UID 10001 and reject false NFS evidence"},
    NFS: {"Verify root squash, UID 10001 denial and storage.local restart on NFSv4"},
    PEERS: {"Exchange authenticated frames and restart both nodes"},
    "Fast Go race": {"Race test"},
    "Production process E2E": {"Runtime Host process acceptance", "Storage provider process acceptance"},
}
SOURCES = {
    FAST: "imports fuzz witness",
    FRONT: "vectors qr browse",
    BROWSER: "identity reenroll tracks play resume transfer cross vertical redial",
    MOBILE: "webkit",
    MIGRATION: "upgrade logout mount quota secrets",
    NFS: "nfs nfs-restore",
    PEERS: "direct relay partition",
}
JOB = {"@" + label: job for job, labels in SOURCES.items() for label in labels.split()}


def api(path):
    return json.loads(subprocess.check_output(["gh", "api", f"repos/{REPO}/actions/runs/{path}"]))


def checked_jobs(run, jobs, sha, workflow, required):
    if (run["head_sha"] != sha or run["head_branch"] != BRANCH or run["event"] != "push"
            or run["path"] != ".github/workflows/" + workflow or run["status"] != "completed"
            or run["conclusion"] != "success" or run["head_repository"]["full_name"] != REPO):
        raise ValueError("Run identity or conclusion mismatch")
    links = {}
    for job in jobs:
        if job["name"] not in required:
            continue
        if (job["name"] in links or job["head_sha"] != sha or job["run_id"] != run["id"]
                or job["run_attempt"] != run["run_attempt"] or job["conclusion"] != "success"
                or not REQUIRED_STEPS[job["name"]].issubset({s["name"] for s in job["steps"]})
                or any(s["conclusion"] != "success" for s in job["steps"])):
            raise ValueError("Missing, repeated or unsuccessful evidence: " + job["name"])
        links[job["name"]] = job["html_url"]
    if set(links) != required:
        raise ValueError("Missing required jobs: " + str(required - set(links)))
    return links


def main(ci_id, docker_id):
    sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    if subprocess.call(["git", "diff", "--quiet", "HEAD", "--", str(LEDGER)], cwd=ROOT):
        raise ValueError("Uncommitted requirement ledger")
    links = {}
    runs = []
    for run_id, workflow, required in [(int(ci_id), "ci.yml", CI),
                                       (int(docker_id), "storage-provider-linux-acceptance.yml", DOCKER)]:
        run = api(run_id)
        jobs = api(f"{run_id}/jobs?per_page=100")["jobs"]
        links.update(checked_jobs(run, jobs, sha, workflow, required))
        runs.append(run["html_url"])
    counts = Counter()
    with LEDGER.open(encoding="utf-8") as source:
        writer = csv.writer(sys.stdout, delimiter="\t")
        writer.writerow(["id", "sha", "development", "external", "evidence", "url"])
        for row in csv.DictReader(source, delimiter="\t"):
            ref = row["evidence"]
            ext = row["external"]
            if ref == "@ci":
                result, url = "VERIFIED", " ".join(runs)
            elif row["automation"] == "NA":
                result, url = "MANUAL", ""
            elif row["product"] != "YES" or row["integration"] != "YES":
                result, url = "OPEN", ""
            elif ref in {"@nfs", "@nfs-restore", "@partition", "@redial"}:
                result, url = "VERIFIED", links[JOB[ref]]
            elif row["automation"] != "PASS":
                result, url = "OPEN", ""
            else:
                result, url = "VERIFIED", links[JOB[ref] if ref.startswith("@") else FAST]
            counts[result, ext != "-"] += 1
            writer.writerow([row["id"], sha, result, "-" if ext == "-" else "BLOCKED_EXTERNAL/" + ext, ref, url])
    for (result, external), count in sorted(counts.items()):
        print(result, "external pending" if external else "no external gate", count, file=sys.stderr)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit("usage: python3 scripts/report_v02_requirements.py CI_RUN_ID DOCKER_RUN_ID")
    main(*sys.argv[1:])
