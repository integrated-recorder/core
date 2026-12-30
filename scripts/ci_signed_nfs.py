"""Run only on the ephemeral release runner, before granting publication."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

from ci_archive_performance_metrics import wait
from test_storage_provider_linux_acceptance import bootstrap_and_capture_session, installed_api, docker
from verify_stable_assets import verify, require, ROLES


SHA022 = "153673bc994c9b85e14c579391168bde4e2a505b"
SHA023 = "6eb8a412bf5ed82f2af6745d8d757c1438351870"
SHA024 = "f2cb82654360214e08b3b9279df22c5d41cfe4dc"
SHA025 = "e52fe6185ece0ea7dad6de62e7020f20454296d7"
SHA026 = "97b3e92c081fc5d140f5c867a1733abc79418925"
SHA027 = "f52dd25ad6506f47c45e22ec6f1a0eba94e3a266"


def upgrade_pair(ref, sha):
    if ref == "refs/tags/v0.2.8":
        return "0.2.7", SHA027, "0.2.8", sha
    if ref == "refs/tags/v0.2.7":
        return "0.2.6", SHA026, "0.2.7", sha
    if ref == "refs/tags/v0.2.6":
        return "0.2.5", SHA025, "0.2.6", sha
    if ref == "refs/tags/v0.2.5":
        return "0.2.4", SHA024, "0.2.5", sha
    if ref == "refs/tags/v0.2.4":
        return "0.2.3", SHA023, "0.2.4", sha
    require(ref == "refs/heads/feat/v0.2-m0-foundation", "unexpected signed upgrade ref")
    return "0.2.4", SHA024, "0.2.5", SHA025


def exercise_web_upgrade(volume, image, bundle, trust, prior, source, version, target, root, network=None):
    """Drive the real Chrome path. The release job verifies its assets before entering."""
    import ci_live_nfs as live
    name = "ir-web-" + uuid.uuid4().hex
    private_link = version in ("0.2.7", "0.2.8") and network is None
    if private_link:
        network = name + "-hls"
        (root / "live-build").mkdir()
        live.make_segments(root / "live-build", os.environ.copy())
        docker(["network", "create", "--internal", "--subnet", "192.31.196.248/29",
                "--gateway", "192.31.196.249", network])
    try:
        start = time.monotonic()
        docker(["run", "-d", "--name", name, "-p", "127.0.0.1::8080",
                "--mount", "type=volume,src=" + volume + ",dst=/data/recordings,volume-nocopy",
                "--mount", "type=bind,src=" + str(bundle) + ",dst=/signed,readonly",
                "-e", "IR_RELEASE_BUNDLE_DIR=/signed", "-e", "IR_RELEASE_TRUSTED_KEYS_JSON=" + trust, image])
        if network:
            docker(["network", "connect", network, name])
        port = int(docker(["port", name, "8080/tcp"]).stdout.strip().split(":")[-1])
        wait(port, start, 90, name)
        docker(["exec", name, "sh", "-ec",
                "grep ' /data/recordings ' /proc/self/mountinfo | grep ' - nfs ' | grep 'vers=3'"])
        owner = bootstrap_and_capture_session(port)
        for step in ("begin", "storage-test", "complete"):
            result = installed_api(port, owner, "/api/setup/" + step, "POST", {})
        require(result["state"] == "ready", "setup")
        previous = installed_api(port, owner, "/api/runtime/update")
        require(all(previous[r]["version"] == prior and previous[r]["commit"] == source
                    for r in ("host", "application", "active_control", "default_engine")), "baseline identity")

        def activate():
            env = dict(os.environ, IR_TEST_ORIGIN=f"http://127.0.0.1:{port}", IR_TEST_OWNER_COOKIE=owner,
                       IR_TEST_STABLE_COMMIT=target)
            env.pop("IR_INSTALL_GITHUB_API_TOKEN", None)
            subprocess.run(["node", "scripts/test-stable-web-update.mjs"], check=True, env=env, timeout=100 if version in ("0.2.7", "0.2.8") else 360)

        media = None
        if version in ("0.2.7", "0.2.8"):
            media = live.exercise(root, name, port, owner, network, "local", version,
                                  web_activate=activate, signed_bundle=bundle)
        else:
            activate()
        for attempt in range(2):
            if attempt:
                docker(["restart", name])
                port = int(docker(["port", name, "8080/tcp"]).stdout.strip().split(":")[-1])
                wait(port, time.monotonic(), 90, name)
            state = installed_api(port, owner, "/api/runtime/update")
            require(state["host"]["version"] == prior and state["host"]["commit"] == source, "Host changed")
            for role in ("application", "active_control", "default_engine"):
                require(state[role]["version"] == version and state[role]["commit"] == target, role)
            if version in ("0.2.4", "0.2.5", "0.2.6", "0.2.7", "0.2.8"):
                require(installed_api(port, owner, "/api/restored-archives").get("restored_archives") == [],
                        "restored archive list after the signed update")
                require(installed_api(port, owner, "/api/retention/candidates").get("enabled") is False,
                        "retention must remain disabled after the signed update")
                require(installed_api(port, owner, "/api/watches").get("items") == [],
                        "watch list after the signed update")
        if media:
            live.verify(port, owner, *media)
        print("Signed NFSv3 Chrome update and restart verified", prior, version, target, flush=True)
    finally:
        docker(["rm", "-fv", name], check=False)
        if private_link:
            docker(["network", "rm", network], check=False)


if __name__ == "__main__":
    require(os.environ.get("GITHUB_REPOSITORY") == "integrated-recorder/core"
            and os.environ.get("IR_RUNNER_KIND") == "github-hosted" and os.environ.get("GITHUB_ACTIONS") == "true",
            "disposable runner required")
    volume = sys.argv[1]
    require(volume.startswith("ir-archive-nfs.") and volume.endswith("-v3"), "unexpected test volume")
    opts = json.loads(docker(["volume", "inspect", volume]).stdout)[0]["Options"]
    require(opts["type"] == "nfs" and "vers=3" in opts["o"].split(",") and "addr=127.0.0.1" in opts["o"].split(","),
            "expected isolated NFSv3 export")
    # Before publishing, boot the previous stable Host. The rehearsal on the
    # development branch exercises the same steps with two published versions.
    prior, source, version, target = upgrade_pair(os.environ["GITHUB_REF"], os.environ["GITHUB_SHA"])
    for tag, expected in ((prior, source), (version, target)):
        commit = subprocess.check_output(["git", "rev-parse", "refs/tags/v" + tag + "^{commit}"], text=True).strip()
        require(commit == expected, "unexpected release tag commit for " + tag)
    dist = Path(os.environ["IR_SIGNED_ASSETS"])
    verify(dist, version, target)
    name = "ir-signed-" + uuid.uuid4().hex
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        code, bundle = root / "src", root / "bundle"
        code.mkdir()
        bundle.mkdir()
        with (root / "src.tar").open("wb") as f:
            subprocess.run(["git", "archive", source], stdout=f, check=True)
        subprocess.run(["tar", "xf", str(root / "src.tar"), "-C", str(code)], check=True)
        stamp = subprocess.check_output(["git", "show", "-s", "--format=%cI", source], text=True).strip()
        subprocess.run(["docker", "build", "-q", "-t", name, "--build-arg", "VERSION=" + prior,
                        "--build-arg", "COMMIT=" + source, "--build-arg", "BUILD_TIME=" + stamp,
                        "--build-arg", "RELEASE_CHANNEL=stable", str(code)], check=True)
        for suffix in (".json", ".json.sig"):
            shutil.copyfile(dist / ("release-linux-amd64" + suffix), bundle / ("release" + suffix))
        for role in ROLES:
            shutil.copyfile(dist / (role + "-linux-amd64"), bundle / (role + "-linux-amd64"))
        exercise_web_upgrade(volume, name, bundle, (dist / "release-trust.json").read_text().strip(),
                             prior, source, version, target, root)
