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

if __name__ == "__main__":
    require(os.environ.get("GITHUB_REPOSITORY") == "integrated-recorder/core"
            and os.environ.get("IR_RUNNER_KIND") == "github-hosted" and os.environ.get("GITHUB_ACTIONS") == "true",
            "disposable runner required")
    volume = sys.argv[1]
    require(volume.startswith("ir-archive-nfs.") and volume.endswith("-v3"), "unexpected test volume")
    opts = json.loads(docker(["volume", "inspect", volume]).stdout)[0]["Options"]
    require(opts["type"] == "nfs" and "vers=3" in opts["o"].split(",") and "addr=127.0.0.1" in opts["o"].split(","),
            "expected isolated NFSv3 export")
    release = os.environ["GITHUB_REF"] == "refs/tags/v0.2.1"
    SHA020 = "46f5f4b092755bfd9bcc08e7f8b45bb40376c866"
    target = os.environ["GITHUB_SHA"] if release else SHA020
    version = "0.2.1" if release else "0.2.0"
    source = SHA020 if release else "9d8d1bf48d35be48d8d0420f96937ef8d2794765"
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
        prior = "0.2.0" if release else "0.2.0-dev.g" + source
        channel = "stable" if release else "prerelease"
        subprocess.run(["docker", "build", "-q", "-t", name, "--build-arg", "VERSION=" + prior,
                        "--build-arg", "COMMIT=" + source, "--build-arg", "BUILD_TIME=" + stamp,
                        "--build-arg", "RELEASE_CHANNEL=" + channel, str(code)], check=True)
        for suffix in (".json", ".json.sig"):
            shutil.copyfile(dist / ("release-linux-amd64" + suffix), bundle / ("release" + suffix))
        for role in ROLES:
            shutil.copyfile(dist / (role + "-linux-amd64"), bundle / (role + "-linux-amd64"))
        try:
            start = time.monotonic()
            docker(["run", "-d", "--name", name, "-p", "127.0.0.1::8080",
                    "--mount", "type=volume,src=" + volume + ",dst=/data/recordings,volume-nocopy",
                    "--mount", "type=bind,src=" + str(bundle) + ",dst=/signed,readonly",
                    "-e", "IR_RELEASE_BUNDLE_DIR=/signed",
                    "-e", "IR_RELEASE_TRUSTED_KEYS_JSON=" + (dist / "release-trust.json").read_text().strip(), name])
            port = int(docker(["port", name, "8080/tcp"]).stdout.strip().split(":")[-1])
            wait(port, start, 90, name)
            owner = bootstrap_and_capture_session(port)
            for step in ("begin", "storage-test", "complete"):
                result = installed_api(port, owner, "/api/setup/" + step, "POST", {})
            require(result["state"] == "ready", "setup")
            subprocess.run(["node", "scripts/test-stable-web-update.mjs"], check=True, env=dict(
                os.environ, IR_TEST_ORIGIN=f"http://127.0.0.1:{port}", IR_TEST_OWNER_COOKIE=owner,
                IR_TEST_STABLE_COMMIT=target))
            for attempt in range(2):
                if attempt:
                    docker(["restart", name])
                    port = int(docker(["port", name, "8080/tcp"]).stdout.strip().split(":")[-1])
                    wait(port, time.monotonic(), 90, name)
                state = installed_api(port, owner, "/api/runtime/update")
                require(state["host"]["commit"] == source, "Host changed")
                for role in ("application", "active_control", "default_engine"):
                    require(state[role]["version"] == version and state[role]["commit"] == target, role)
            print("Signed NFSv3 Chrome update and restart verified", prior, version, target)
        finally:
            docker(["rm", "-fv", name], check=False)
