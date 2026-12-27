"""Official NFS provider adoption on the disposable Linux acceptance runner."""

import json
import os
from pathlib import Path
import re
import subprocess
import time
import unittest
from unittest import mock
import urllib.error
import urllib.request
import uuid

import install
import test_storage_provider_linux_acceptance as fixtures


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def hashes(root):
    # The archive contains private files owned by the product's UID. Read
    # through the independent kernel NFS mount as that same numeric UID.
    program = """
import hashlib, json, pathlib, sys
root = pathlib.Path(sys.argv[1])
result = {}
for path in sorted(root.rglob("*")):
    if path.is_symlink():
        raise SystemExit("unexpected archive symlink")
    if path.is_file():
        result[str(path.relative_to(root))] = hashlib.sha256(path.read_bytes()).hexdigest()
print(json.dumps(result))
"""
    output = subprocess.check_output(
        ["sudo", "setpriv", "--reuid=10001", "--regid=10001", "--clear-groups",
         "/usr/bin/python3", "-c", program, str(root)], text=True)
    result = json.loads(output)
    require(bool(result), "the baseline archive is empty")
    return result


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def browser(port, owner, exported, step, instance=""):
    env = dict(os.environ, IR_TEST_ORIGIN=f"http://127.0.0.1:{port}", IR_TEST_OWNER_COOKIE=owner,
               IR_TEST_NFS_EXPORT=str(exported), IR_TEST_NFS_STEP=step, IR_TEST_NFS_ID=instance)
    env.pop("IR_INSTALL_GITHUB_API_TOKEN", None)
    raw = subprocess.check_output(["node", "scripts/test-nfs-adoption.mjs"], env=env, text=True, timeout=360)
    print(f"Chrome NFS {step} verified", flush=True)
    return json.loads(raw) if raw else None


def api(port, cookie, path, method="GET", body=None, expected=200):
    origin = f"http://127.0.0.1:{port}"
    headers = {"Cookie": cookie, "Origin": origin}
    if body is not None:
        import http.cookies
        headers["Content-Type"] = "application/json"
        headers["X-CSRF-Token"] = http.cookies.SimpleCookie(cookie)["ir_csrf"].value
    request = urllib.request.Request(origin + path, method=method, headers=headers,
                                     data=None if body is None else json.dumps(body).encode())
    try:
        response = urllib.request.build_opener(NoRedirect()).open(request, timeout=180)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        require(response.status == expected, f"{method} {path}: HTTP {response.status}, expected {expected}")
        raw = response.read()
        return json.loads(raw) if raw else None


def wait_ready(port):
    for _ in range(180):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=2) as response:
                if response.status == 200:
                    return
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(1)
    raise AssertionError("candidate Runtime Host did not become healthy")


def active_set(container):
    state, generation = fixtures.active_generation(container)
    require(bool(generation.get("storage_provider_set_id")), "active generation has no storage pin")
    return generation["storage_provider_set_id"]


def write_fixture(container, action, set_id):
    binary = os.environ["IR_DOCKER_ARCHIVE_FIXTURE_BINARY"]
    target = "/tmp/ir-nfs-adoption-write.test"
    fixtures.docker(["cp", binary, f"{container}:{target}"])
    result = fixtures.docker([
        "exec", "--user", "10001:10001",
        "-e", f"IR_DOCKER_ARCHIVE_FIXTURE_ACTION={action}",
        "-e", "IR_DOCKER_ARCHIVE_FIXTURE_DATA_DIR=/data",
        "-e", f"IR_DOCKER_ARCHIVE_FIXTURE_SET_ID={set_id}",
        container, target, "-test.run", "^TestNFSAdoptionWriteFixture$", "-test.v",
    ])
    require("--- PASS: TestNFSAdoptionWriteFixture" in result.stdout, "new-write fixture did not run")


@unittest.skipUnless(os.environ.get("IR_NFS_ADOPTION_ROOT"), "requires the isolated NFS adoption workflow")
class Adoption(unittest.TestCase):
    def test_product(self):
        require(os.environ.get("GITHUB_ACTIONS") == "true" and
                os.environ.get("IR_RUNNER_KIND") == "github-hosted" and
                os.environ.get("RUNNER_OS") == "Linux" and
                os.environ.get("GITHUB_REPOSITORY") == "integrated-recorder/core" and
                os.environ.get("GITHUB_REF") in ("refs/heads/feat/v0.2-nfs-adoption", "refs/heads/main", "refs/tags/v0.2.3"),
                "requires disposable Linux acceptance workflow")
        sha = os.environ["GITHUB_SHA"]
        require(re.fullmatch(r"[0-9a-f]{40}", sha), "invalid candidate SHA")
        root = Path(os.environ["IR_NFS_ADOPTION_ROOT"])
        exported = Path(os.environ["IR_NFS_ADOPTION_EXPORT"])
        client = Path(os.environ["IR_NFS_ADOPTION_CLIENT"])
        require(root.parent == Path("/tmp") and root.name.startswith("ir-nfs-adoption.")
                and exported == root / "export" and client == root / "client", "invalid fixture paths")
        archive = client / "archive"
        app = root / "app"
        project = "ir-adoption-" + uuid.uuid4().hex[:12]
        state_volume = project + "-state"
        nfs_volume = project + "-nfs3"
        initial_dir = root / "initial"
        initial_dir.mkdir()
        container = project + "-candidate"
        with mock.patch.object(install, "COMPOSE_PROJECT", project), mock.patch.object(install, "STATE_VOLUME", state_volume):
            try:
                args = install.cli_parser().parse_args([
                    "--version", "v0.2.2", "--install-dir", str(app),
                    "--recordings-dir", str(initial_dir), "--disable-identity-network", "--disable-peer-ice",
                ])
                install.install(args)
                meta = install.load_metadata(app / "deployment.json")
                require(meta["release"]["tag"] == "v0.2.2" and meta["state_volume"] == state_volume and
                        meta["release"]["commit"] == "153673bc994c9b85e14c579391168bde4e2a505b",
                        "baseline is not the pinned official release")
                # Reproduce the existing Docker named volume before writing
                # the first recording. Inspect it through a separate mount.
                fixtures.docker(["volume", "create", "--driver", "local", "--opt", "type=nfs",
                    "--opt", "o=addr=127.0.0.1,vers=3,proto=tcp,mountproto=tcp,hard,nosuid,nodev,noexec",
                    "--opt", f"device=:{exported}/archive", nfs_volume])
                compose = app / "compose.yaml"
                install.run(install.compose_command(compose, "stop", "archiver"))
                text = compose.read_text()
                bind = install.archive_mount("/data/recordings", str(initial_dir), None)
                require(text.count(bind) == 1, "initial bind is ambiguous")
                text = text.replace(bind, install.archive_mount("/data/recordings", "", nfs_volume))
                compose.write_text(text.rstrip() + "\n" + install.external_archive(nfs_volume))
                install.run(install.compose_command(compose, "up", "-d", "--no-build", "--wait",
                                                    "--wait-timeout", "180", "archiver"))
                port, https_port = int(meta["port"]), int(meta["https_port"])
                baseline = fixtures.compose_container(app)
                inspect = json.loads(fixtures.docker(["inspect", baseline]).stdout)[0]
                require(any(m["Destination"] == "/data/recordings" and m.get("Name") == nfs_volume
                            for m in inspect["Mounts"]), "baseline archive volume missing")
                mounts = fixtures.docker(["exec", baseline, "sh", "-ec",
                    "grep ' /data/recordings ' /proc/self/mountinfo | grep ' - nfs ' | grep 'vers=3'"])
                require(mounts.returncode == 0, "baseline is not on NFSv3")
                owner = fixtures.bootstrap_and_capture_session(port)
                api(port, owner, "/api/setup/begin", "POST", {})
                probe = api(port, owner, "/api/setup/storage-test", "POST", {})
                require(probe.get("write_test") == "passed" and probe.get("durability_test") == "passed",
                        "baseline setup storage check failed")
                require(api(port, owner, "/api/setup/complete", "POST", {}).get("state") == "ready",
                        "baseline setup failed")
                viewer_data = {"login": "nfs-viewer", "password": uuid.uuid4().hex}
                api(port, owner, "/api/users", "POST", {**viewer_data, "roles": ["viewer"]}, expected=201)
                viewer = fixtures.login_upgrade_viewer(port, viewer_data)
                original_set = active_set(baseline)
                fixtures.run_upgrade_archive_fixture(self, baseline, "create", original_set)
                fixtures.check_upgrade_vod(self, port, viewer)
                original_hashes = hashes(archive)
                print("Official Core 0.2.2 archive on Docker NFSv3 volume, hashed files", len(original_hashes), flush=True)
                install.run(install.compose_command(app / "compose.yaml", "stop", "archiver"))

                env = [
                    "ADDR=127.0.0.1:" + str(port), "DATA_DIR=/data", "ADAPTER_DIR=/external-adapters",
                    "IR_HTTP_PUBLIC_PORT=" + str(port), "IR_HTTPS_LISTEN_ADDR=127.0.0.1:" + str(https_port),
                    "IR_HTTPS_PUBLIC_PORT=" + str(https_port), "COOKIE_SECURE=0",
                    "IR_ALLOW_OPERATOR_PLUGINS=0",
                    "IR_IMAGE_BUNDLE_UPGRADE_FROM_VERSION=" + meta["release"]["version"],
                    "IR_IMAGE_BUNDLE_UPGRADE_FROM_COMMIT=" + meta["release"]["commit"],
                    "IR_UPGRADE_BUNDLED_LOCAL=1",
                ]

                def start():
                    command = ["run", "-d", "--name", container, "--network", "host",
                               "--mount", f"type=volume,src={state_volume},dst=/data",
                               "--mount", f"type=volume,src={nfs_volume},dst=/data/recordings,volume-nocopy"]
                    for item in env:
                        command.extend(["-e", item])
                    command.append("ir-nfs-adoption:" + sha)
                    fixtures.docker(command)
                    wait_ready(port)
                    env[:] = [v for v in env if not v.startswith(("IR_IMAGE_BUNDLE_UPGRADE_", "IR_UPGRADE_BUNDLED_"))]
                    host = api(port, owner, "/api/runtime/update")["host"]
                    require(host["version"] == "0.2.3" and host["commit"] == sha, "candidate identity")
                    fixtures.docker(["exec", container, "sh", "-ec",
                        "grep ' /data/recordings ' /proc/self/mountinfo | grep ' - nfs ' | grep 'vers=3'"])

                def stop():
                    fixtures.docker(["stop", "-t", "60", container])
                    fixtures.docker(["rm", container])

                new_written = False

                def verify(expected_provider, set_id):
                    primary = api(port, owner, "/api/runtime/storage/provider")["primary"]
                    require(primary.get("provider_id") == expected_provider and primary["state"] == "ready",
                            "unexpected active storage provider")
                    require(active_set(container) == set_id, "active generation pin differs")
                    if expected_provider == "nfs":
                        fs = os.statvfs(archive)
                        capacity = api(port, owner, "/api/system/storage")
                        require(capacity.get("capacity_known") and
                                abs(capacity["filesystem_total_bytes"] - fs.f_blocks * fs.f_frsize) <= fs.f_frsize,
                                "NFS FSSTAT differs from independent kernel mount")
                    require(hashes(archive) == original_hashes, "archive bytes or file inventory changed")
                    fixtures.run_upgrade_archive_fixture(self, container, "verify", set_id)
                    fixtures.check_upgrade_vod(self, port, viewer)
                    if new_written:
                        write_fixture(container, "verify", set_id)

                start()
                require(hashes(archive) == original_hashes, "candidate changed baseline archive bytes")
                plugins = api(port, owner, "/api/runtime/plugins/refresh", "POST", {})
                nfs = next((p for p in plugins["plugins"] if p["id"] == "nfs"), None)
                require(nfs and nfs["type"] == "storage" and nfs["available_version"] == "0.1.0",
                        "official NFS 0.1.0 is not available")
                plugins = api(port, owner, "/api/runtime/plugins/nfs/install", "POST", {})
                nfs = next(p for p in plugins["plugins"] if p["id"] == "nfs")
                require(nfs["installed_version"] == "0.1.0" and nfs["trust"]["provenance"] == "registry" and
                        nfs["trust"]["authority"] == "official" and nfs["trust"]["publisher"] == "first_party" and
                        nfs["trust"]["reviewed"] is True,
                        "NFS provider did not install from the official registry")

                prefix = "/api/runtime/storage/instances"
                instances = api(port, owner, prefix)
                local = next(i for i in instances if i["provider_id"] == "local" and i["active"])
                local_set = local["desired_set_id"]
                verify("local", local_set)

                def create(label, directory):
                    instance = api(port, owner, prefix, "POST", {
                        "display_name": label, "provider_id": "nfs",
                        "values": {"server": "127.0.0.1", "export": str(exported), "directory": directory},
                        "secrets": {},
                    })
                    path = prefix + "/" + instance["id"]
                    api(port, owner, path + "/probe", "POST", {})
                    return instance, path

                wrong, wrong_path = create("Unrelated archive", "unrelated")
                api(port, owner, wrong_path + "/adopt", "POST", {
                    "expected_set_id": wrong["desired_set_id"], "confirm_same_archive": True,
                }, expected=409)
                require(active_set(container) == local_set, "unrelated target changed active generation")
                target = browser(port, owner, exported, "create")
                path = prefix + "/" + target["id"]
                api(port, owner, path + "/activate", "POST", {}, expected=409)
                api(port, owner, path + "/adopt", "POST", {
                    "expected_set_id": "0" * 64, "confirm_same_archive": True,
                }, expected=409)
                browser(port, owner, exported, "adopt", target["id"])
                adopted_id = fixtures.active_generation(container)[0]["active_generation_id"]
                api(port, owner, path + "/adopt", "POST", {
                    "expected_set_id": target["desired_set_id"], "confirm_same_archive": True,
                })
                require(fixtures.active_generation(container)[0]["active_generation_id"] == adopted_id,
                        "idempotent retry created a generation")
                verify("nfs", target["desired_set_id"])
                write_fixture(container, "create", target["desired_set_id"])
                after_write = hashes(archive)
                require(all(after_write.get(path) == digest for path, digest in original_hashes.items()),
                        "NFS write changed the original archive")
                require(len(after_write) > len(original_hashes), "NFS write created no archive files")
                original_hashes = after_write
                new_written = True
                verify("nfs", target["desired_set_id"])
                stop()
                start()
                verify("nfs", target["desired_set_id"])
                require(fixtures.active_generation(container)[0]["active_generation_id"] == adopted_id,
                        "restart changed the adopted generation")
                api(port, owner, prefix + "/" + local["id"] + "/adopt", "POST", {
                    "expected_set_id": local_set, "confirm_same_archive": True,
                })
                verify("local", local_set)
                stop()
                start()
                verify("local", local_set)
                print("Official NFSv3 adoption, restart, reverse adoption and VOD PASS", flush=True)
            finally:
                fixtures.docker(["rm", "-f", container], check=False)
                compose = app / "compose.yaml"
                if compose.exists():
                    install.run(install.compose_command(compose, "down", "--remove-orphans"), check=False)
                fixtures.docker(["volume", "rm", state_volume], check=False)
                fixtures.docker(["volume", "rm", nfs_volume], check=False)


if __name__ == "__main__":
    unittest.main()
