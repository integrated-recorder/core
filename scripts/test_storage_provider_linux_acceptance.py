"""Opt-in Linux Docker acceptance for official upgrades and storage diagnostics.

These tests are intended for a fresh ephemeral GitHub Actions runner only.
They use unique Compose projects and named volumes, and cleanup is scoped to
those exact resources. No credentials, external source URLs, or raw provider
stderr are printed.

Run with IR_RUN_STORAGE_UPGRADE_DOCKER_E2E=1 or
IR_RUN_STORAGE_DIAGNOSTIC_DOCKER_E2E=1.
"""

from __future__ import annotations

import base64
import datetime as dt
import hashlib
import http.client
import http.cookies
import json
import os
import re
import shutil
import ssl
import sys
import subprocess
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
import time
import unittest
import uuid
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from unittest import mock

import install


RC9_TAG = "v0.1.0-rc.9"
RC9_COMMIT = "5f7761e32cb1156115c24dfd9e62d49661a16a81"
RC10_TAG = "v0.1.0-rc.10"
RC10_COMMIT = "85e1daa7eba52f562b3b1a1c3ce881c39b9afcd3"
RC12_TAG = "v0.1.0-rc.12"
RC12_COMMIT = "d4a14d4fab908a0cb415dacd47e7f0d9bc63be8d"


def docker(args: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        ["docker", *args], text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False
    )
    if check and result.returncode:
        detail = (result.stderr or result.stdout).strip()
        if len(detail) > 1200:
            detail = detail[-1200:]
        raise AssertionError(f"docker command failed ({result.returncode}): {args[0]}\n{detail}")
    return result


def compose_file_for(install_dir: Path) -> Path:
    pending = install_dir / "compose.pending.yaml"
    current = install_dir / "compose.yaml"
    return current if current.exists() else pending


def compose_container(install_dir: Path) -> str:
    path = compose_file_for(install_dir)
    result = install.run(install.compose_command(path, "ps", "-q", "archiver"), check=False)
    container_id = result.stdout.strip()
    if result.returncode or not container_id:
        raise AssertionError("isolated Compose project has no Runtime Host container")
    return container_id


def generation_snapshot(container_id: str) -> dict:
    output = docker(["exec", container_id, "cat", "/data/runtime/state/generations.json"]).stdout
    return json.loads(output)


def active_generation(container_id: str) -> tuple[dict, dict]:
    state = generation_snapshot(container_id)
    active_id = state.get("active_generation_id")
    generation = state.get("generations", {}).get(active_id)
    if not active_id or not isinstance(generation, dict) or generation.get("state") != "active":
        raise AssertionError("Runtime Host did not persist one active application generation")
    return state, generation


def assert_storage_pin(test: unittest.TestCase, container_id: str, set_id: str) -> dict:
    catalog_root = "/data/runtime/storage-providers"
    catalog = json.loads(docker(["exec", container_id, "cat", f"{catalog_root}/state.json"]).stdout)
    manifest_path = f"{catalog_root}/sets/{set_id}/manifest.json"
    manifest = json.loads(docker(["exec", container_id, "cat", manifest_path]).stdout)
    artifact = manifest.get("artifact")
    test.assertIsInstance(artifact, dict)
    digest = artifact.get("digest")
    test.assertRegex(digest or "", r"^[0-9a-f]{64}$")
    docker(["exec", container_id, "/bin/sh", "-ec", f"test -x {catalog_root}/artifacts/{digest}/provider"])
    return catalog


def assert_running_identity(test: unittest.TestCase, container_id: str, tag: str, commit: str) -> dict:
    inspect = json.loads(docker(["inspect", container_id]).stdout)[0]
    test.assertEqual(inspect["State"]["Status"], "running")
    test.assertEqual(inspect["State"]["Health"]["Status"], "healthy")
    labels = inspect["Config"].get("Labels") or {}
    test.assertEqual(labels.get("org.opencontainers.image.version"), tag[1:])
    test.assertEqual(labels.get("org.opencontainers.image.revision"), commit)
    test.assertEqual(labels.get("com.integrated-recorder.release-channel"), "prerelease")
    state, generation = active_generation(container_id)
    test.assertEqual(generation["version"], tag[1:])
    test.assertEqual(generation["commit"], commit)
    test.assertTrue(generation.get("storage_provider_set_id"))
    test.assertTrue(generation.get("adapter_set_id"))
    return {"registry": state, "generation": generation}


def generation_pins(generation: dict) -> tuple:
    return tuple(generation.get(key) for key in (
        "adapter_set_id", "storage_provider_set_id", "storage_instance_id",
    ))


def observe_first_activation(project, baseline_container, stopped):
    """Read the candidate registry before the independent periodic adapter pass."""
    while not stopped.wait(0.1):
        containers = docker([
            "ps", "--no-trunc", "--filter", f"label=com.docker.compose.project={project}",
            "--filter", "label=com.docker.compose.service=archiver", "-q",
        ]).stdout.split()
        if len(containers) != 1 or containers[0] == baseline_container:
            continue
        result = docker(["exec", containers[0], "cat", "/data/runtime/state/generations.json"], check=False)
        if result.returncode:
            continue
        registry = json.loads(result.stdout)
        active = registry["generations"][registry["active_generation_id"]]
        if active["commit"] != RC12_COMMIT:
            return registry
    raise AssertionError("candidate activation not observed during Compose replacement")


def bundled_hls_digest(test, container, set_id):
    test.assertRegex(set_id, r"^[a-zA-Z0-9_-]+$")
    manifest = json.loads(docker([
        "exec", container, "cat", f"/data/runtime/adapters/sets/{set_id}/adapter-set.json",
    ]).stdout)
    entries = manifest["entries"]
    test.assertEqual([item["adapter_id"] for item in entries], ["hls"])
    test.assertEqual(entries[0]["attestation"]["provenance"], "bundled")
    digest = docker(["exec", container, "sha256sum", "/adapters/integrated-recorder-adapter-hls"]).stdout.split()[0]
    test.assertEqual(entries[0]["artifact_sha256"], digest)
    return digest


def state_marker(container_id: str, name: str) -> None:
    docker([
        "exec", "--user", f"{install.CONTAINER_UID}:{install.CONTAINER_GID}", container_id,
        "/bin/sh", "-ec", f"printf preserved > /data/{name} && test \"$(cat /data/{name})\" = preserved",
    ])


def release_directories(container_id: str) -> set[str]:
    output = docker([
        "exec", container_id, "/bin/sh", "-c",
        'for d in /data/runtime/releases/release-*; do if [ -d "$d" ]; then basename "$d"; fi; done',
    ]).stdout
    return set(output.splitlines())


def run_upgrade_archive_fixture(test: unittest.TestCase, container_id: str, action: str, set_id: str) -> None:
    """Exercise a real v2 archive through the container's pinned provider."""
    binary = os.environ.get("IR_DOCKER_ARCHIVE_FIXTURE_BINARY", "")
    if not binary or not Path(binary).is_file():
        test.fail("Linux acceptance did not provide the compiled storageprocess archive fixture test binary")
    container_binary = "/tmp/ir-storage-upgrade-archive-fixture.test"
    docker(["cp", binary, f"{container_id}:{container_binary}"])
    result = docker([
        "exec", "--user", f"{install.CONTAINER_UID}:{install.CONTAINER_GID}",
        "--env", f"IR_DOCKER_ARCHIVE_FIXTURE_ACTION={action}",
        "--env", f"IR_DOCKER_ARCHIVE_FIXTURE_DATA_DIR=/data",
        "--env", f"IR_DOCKER_ARCHIVE_FIXTURE_SET_ID={set_id}",
        container_id, container_binary, "-test.run", "^TestDockerImageUpgradeArchiveFixture$", "-test.v",
    ])
    test.assertIn("PASS", result.stdout)
    test.assertNotIn("FAIL", result.stdout)


def run_upgrade_recovery_fixture(test: unittest.TestCase, container_id: str, action: str) -> None:
    """Exercise both product stores only in the disposable v0.2 upgrade containers."""
    binary = os.environ.get("IR_DOCKER_RECOVERY_FIXTURE_BINARY", "")
    test.assertTrue(Path(binary).is_file(), "missing compiled replication fixture test binary")
    target = "/tmp/ir-upgrade-recovery.test"
    docker(["cp", binary, f"{container_id}:{target}"])
    result = docker([
        "exec", "--user", f"{install.CONTAINER_UID}:{install.CONTAINER_GID}",
        "--env", f"IR_DOCKER_RECOVERY_FIXTURE_ACTION={action}",
        container_id, target, "-test.run", "^TestDockerUpgradeRecoveryFixture$", "-test.v",
    ])
    test.assertIn("--- PASS: TestDockerUpgradeRecoveryFixture", result.stdout)


def check_upgrade_vod(test: unittest.TestCase, port: int, viewer: str) -> None:
    """Read TestDockerImageUpgradeArchiveFixture through the installed viewer API."""
    base = "/api/recordings/8a6c9c2e9d5140a8b7f00ce67a00c001/play/"

    def read(path: str, *, partial=False) -> bytes:
        # Keep the disposable session on loopback. Never follow redirects or
        # send a request to a URL supplied by the playlist.
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
        try:
            headers = {"Cookie": viewer}
            if partial:
                headers["Range"] = "bytes=2-7"
            connection.request("GET", path, headers=headers)
            with connection.getresponse() as response:
                test.assertEqual(response.status, 206 if partial else 200, path)
                data = response.read(65537)
                test.assertLessEqual(len(data), 65536)
                return data
        finally:
            connection.close()

    master = read(base + "master.m3u8").decode().splitlines()
    track = base + "tracks/main/playlist.m3u8"
    test.assertIn(track, master)
    lines = read(track).decode().splitlines()
    test.assertEqual(lines[-1], "#EXT-X-ENDLIST")
    init = base + "segments/init-upgrade-fixture"
    test.assertIn(f'#EXT-X-MAP:URI="{init}"', lines)
    test.assertEqual(read(init), b"upgrade-fixture-init-segment")
    media = [base + f"segments/seg-{index:020d}" for index in (1, 2)]
    test.assertEqual([line for line in lines if line and not line.startswith("#")], media)
    for path, suffix in zip(media, (b"one", b"two")):
        payload = b"upgrade-fixture-media-segment-" + suffix
        test.assertEqual(read(path), payload)
        test.assertEqual(read(path, partial=True), payload[2:8])
    print("Installed VOD PASS: viewer session, init, ordered media and byte ranges")


def bootstrap_and_capture_session(port: int) -> str:
    """Bootstrap an isolated installed Runtime Host and return its cookie header."""
    origin = f"http://127.0.0.1:{port}"
    with urllib.request.urlopen(origin + "/api/setup/status", timeout=10) as response:
        status = json.loads(response.read())
    if status.get("state") not in ("uninitialized", "setup_in_progress") or status.get("administrator_configured"):
        raise AssertionError("fresh RC12 Docker installation was not in first-owner setup state")
    body = json.dumps({"login": "rc12-migration-owner", "password": uuid.uuid4().hex}).encode()
    request = urllib.request.Request(
        origin + "/api/auth/bootstrap", data=body, method="POST",
        headers={"Content-Type": "application/json", "Origin": origin},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        payload = json.loads(response.read())
        cookie_headers = response.headers.get_all("Set-Cookie") or []
    if payload.get("authenticated") is not True:
        raise AssertionError("RC12 first Owner bootstrap did not create an authenticated session")
    return session_cookies(cookie_headers)


def session_cookies(cookie_headers: list[str]) -> str:
    jar = http.cookies.SimpleCookie()
    for header in cookie_headers:
        jar.load(header)
    session = jar.get("ir_session")
    csrf = jar.get("ir_csrf")
    if session is None or csrf is None:
        raise AssertionError("RC12 authentication did not issue both session and CSRF cookies")
    return f"ir_session={session.value}; ir_csrf={csrf.value}"


def assert_authenticated_session(port: int, cookie_header: str) -> None:
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}/api/auth/session",
        headers={"Cookie": cookie_header},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        session = json.loads(response.read())
    if session.get("authenticated") is not True or session.get("needs_bootstrap") is True:
        raise AssertionError("persisted RC12 Owner session did not survive image upgrade or restart")


def installed_api(port: int, cookie: str, path: str, method="GET", payload=None) -> dict:
    origin = f"http://127.0.0.1:{port}"
    headers = {"Cookie": cookie, "Origin": origin}
    if payload is not None:
        headers["X-CSRF-Token"] = http.cookies.SimpleCookie(cookie)["ir_csrf"].value
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(
        origin + path, headers=headers, method=method,
        data=None if payload is None else json.dumps(payload).encode(),
    )
    with urllib.request.urlopen(request, timeout=15) as response:
        return json.loads(response.read())


def check_integrity_setting(state: dict, *, pending: bool) -> None:
    if state["settings"]["integrity"]["concurrency"] != 3:
        raise AssertionError("RC12 integrity concurrency was not preserved")
    if ("integrity.concurrency" in state["restart_required"]) != pending:
        raise AssertionError("unexpected integrity concurrency restart status")


class UpgradeSettingsTests(unittest.TestCase):
    def test_integrity_setting_across_restart(self):
        state = {"settings": {"integrity": {"concurrency": 3}},
                 "restart_required": ["integrity.concurrency"]}
        check_integrity_setting(state, pending=True)
        with self.assertRaisesRegex(AssertionError, "restart status"):
            check_integrity_setting(state, pending=False)
        state["restart_required"] = ["replication.provider_capacity_bytes"]
        check_integrity_setting(state, pending=False)
        state["settings"]["integrity"]["concurrency"] = 2
        with self.assertRaisesRegex(AssertionError, "not preserved"):
            check_integrity_setting(state, pending=False)


def login_upgrade_viewer(port: int, viewer: dict) -> str:
    origin = f"http://127.0.0.1:{port}"
    request = urllib.request.Request(
        origin + "/api/auth/login", data=json.dumps(viewer).encode(), method="POST",
        headers={"Content-Type": "application/json", "Origin": origin},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return session_cookies(response.headers.get_all("Set-Cookie") or [])


def assert_signed_out_session(port: int, cookie: str) -> None:
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}/api/auth/session", headers={"Cookie": cookie},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        session = json.loads(response.read())
    if (session.get("auth_enabled") is not True or session.get("authenticated") is not False
            or session.get("needs_bootstrap") is not False):
        raise AssertionError("signed-out RC12 session was restored or setup state changed")


def legacy_plugin_scope_filename() -> str:
    # Go's RC12 Scope JSON encoding for a plugin-level scope.
    return hashlib.sha256(b'{"plugin_id":"chzzk.source"}').hexdigest() + ".json"


def seed_legacy_plugin_settings(container: str) -> tuple[str, str]:
    """Seed the RC12 file-store format for a previously configured plugin.

    The bundled HLS plugin has no secret fields. This synthetic chzzk.source
    scope matches the RC12 compatibility fixture and represents an installed
    or previously installed external source. No credential leaves stdin.
    """
    values = (json.dumps({"quality": "source"}, separators=(",", ":")) + "\n",
              json.dumps({"credential": uuid.uuid4().hex}, separators=(",", ":")) + "\n")
    command = (
        'umask 077; mkdir -p /data/plugin-config /data/plugin-secrets; '
        'chmod 700 /data/plugin-config /data/plugin-secrets; '
        'IFS= read -r config; IFS= read -r secret; '
        'printf "%s\\n" "$config" > "/data/plugin-config/$1"; '
        'printf "%s\\n" "$secret" > "/data/plugin-secrets/$1"'
    )
    result = subprocess.run(
        ["docker", "exec", "-i", "--user", f"{install.CONTAINER_UID}:{install.CONTAINER_GID}",
         container, "sh", "-ec", command, "fixture", legacy_plugin_scope_filename()],
        input="".join(values), text=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    if result.returncode:
        raise AssertionError("could not seed isolated RC12 plugin settings")
    return tuple(hashlib.sha256(value.encode()).hexdigest() for value in values)


def assert_legacy_plugin_settings(container: str, fingerprints: tuple[str, str]) -> None:
    # Compare private bytes inside the container and check permissions without
    # reading or printing the secret. Hashes belong only to synthetic fixtures.
    command = (
        'for dir in /data/plugin-config /data/plugin-secrets; do '
        'test "$(stat -c %u:%g:%a "$dir")" = 10001:10001:700; '
        'test "$(stat -c %u:%g:%a "$dir/$1")" = 10001:10001:600; done; '
        'test "$(sha256sum "/data/plugin-config/$1" | cut -d " " -f 1)" = "$2"; '
        'test "$(sha256sum "/data/plugin-secrets/$1" | cut -d " " -f 1)" = "$3"'
    )
    result = docker(["exec", "--user", f"{install.CONTAINER_UID}:{install.CONTAINER_GID}",
                     container, "sh", "-ec", command, "fixture", legacy_plugin_scope_filename(),
                     *fingerprints], check=False)
    if result.returncode:
        raise AssertionError("RC12 private plugin settings or permissions changed")


def sign_out_upgrade_viewer(port: int, viewer: dict) -> str:
    # Keep a separate live Viewer session for the migration checks.
    cookie = login_upgrade_viewer(port, viewer)
    origin = f"http://127.0.0.1:{port}"
    request = urllib.request.Request(
        origin + "/api/auth/logout", method="POST",
        headers={"Cookie": cookie, "Origin": origin,
                 "X-CSRF-Token": http.cookies.SimpleCookie(cookie)["ir_csrf"].value},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        if response.status != 204:
            raise AssertionError("RC12 logout did not complete")
    assert_signed_out_session(port, cookie)
    return cookie


def check_viewer_relogin(port: int, viewer: dict, original_cookie: str, expected_id: str) -> None:
    # Existing sessions can survive even if the password verifier is lost.
    fresh = login_upgrade_viewer(port, viewer)
    if fresh.split(";", 1)[0] == original_cookie.split(";", 1)[0]:
        raise AssertionError("viewer login reused the RC12 session")
    if installed_api(port, fresh, "/api/user").get("user_id") != expected_id:
        raise AssertionError("RC12 password did not authenticate the original viewer")


def verify_https_cookies(headers, owner):
    jar = http.cookies.SimpleCookie()
    for header in headers:
        jar.load(header)
    for name in ("ir_session", "ir_csrf"):
        cookie = jar.get(name)
        if not cookie or not cookie["secure"] or cookie["samesite"].lower() != "strict":
            raise AssertionError("HTTPS cookie security policy changed")
    if not jar["ir_session"]["httponly"] or jar["ir_csrf"]["httponly"]:
        raise AssertionError("HTTPS session or CSRF cookie visibility changed")
    if session_cookies(headers) != owner:
        raise AssertionError("HTTPS did not preserve the original Owner session and CSRF cookie")


def pinned_status(metadata, owner, certificate, path):
    # Trust only this disposable RC12 installation's original self-signed leaf.
    # Require the same DER before sending cookies, without following redirects.
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_verify_locations(cadata=certificate)
    conn = http.client.HTTPSConnection("127.0.0.1", int(metadata["https_port"]), timeout=10, context=context)
    try:
        conn.connect()
        if conn.sock.getpeercert(binary_form=True) != ssl.PEM_cert_to_DER_cert(certificate):
            raise AssertionError("RC12 HTTPS certificate changed")
        conn.request("GET", path, headers={"Cookie": owner})
        response = conn.getresponse()
        if response.status != 200:
            raise AssertionError(f"RC12 Owner could not read {path} over pinned TLS")
        if path == "/api/runtime/https":
            verify_https_cookies(response.headers.get_all("Set-Cookie", []), owner)
        return json.loads(response.read())
    finally:
        conn.close()


def verify_bundled_generation(release, generation_id, system, runtime):
    rows = runtime.get("active_generations")
    if not generation_id or not isinstance(rows, list) or len(rows) != 1:
        raise AssertionError("expected one active generation")
    for role, build in (("system", system), ("host", runtime.get("host")),
                        ("application", runtime.get("application")), ("registry", rows[0]),
                        ("control", runtime.get("active_control")), ("engine", runtime.get("default_engine"))):
        if (not isinstance(build, dict) or build.get("commit") != release["commit"]
                or build.get("version") != release["version"]):
            raise AssertionError(f"unexpected bundled {role} build")
        if role in ("registry", "control", "engine") and (
                build.get("id") != generation_id or build.get("state") != "active"):
            raise AssertionError(f"unexpected bundled {role} generation")


def check_pinned_https(container, metadata, owner, certificate, generation_id):
    docker(["exec", container, "sh", "-ec",
            'key=/data/security/https.json; test -f "$key" && test ! -L "$key" && '
            'test "$(stat -c %u:%g:%a "$key")" = 10001:10001:600'])
    status = pinned_status(metadata, owner, certificate, "/api/runtime/https")
    if (not all(status.get(k) is True for k in ("configured", "enabled", "listening", "certificate_ready", "self_signed"))
            or status.get("redirect_http") is not False or status.get("redirect_active") is not False
            or status.get("port") != int(metadata["https_port"]) or "127.0.0.1" not in status["hosts"]):
        raise AssertionError("RC12 HTTPS listener settings changed")
    system = pinned_status(metadata, owner, certificate, "/api/system/info")
    runtime = pinned_status(metadata, owner, certificate, "/api/runtime/update")
    verify_bundled_generation(metadata["release"], generation_id, system, runtime)


class UpgradeCredentialTests(unittest.TestCase):
    def test_changed_leaf_blocks_credentials(self):
        with mock.patch(__name__ + ".docker"), mock.patch.object(ssl, "SSLContext"), \
                mock.patch.object(ssl, "PEM_cert_to_DER_cert", return_value=b"initial"), \
                mock.patch.object(http.client, "HTTPSConnection") as connect:
            conn = connect.return_value
            conn.sock.getpeercert.return_value = b"replacement"
            with self.assertRaisesRegex(AssertionError, "certificate changed"):
                check_pinned_https("fixture", {"https_port": 8443}, "owner", "fixture", "generation")
            conn.request.assert_not_called()
            conn.close.assert_called_once()

    def test_bundled_generation_requires_live_and_persistent_identity_agreement(self):
        build = {"version": "0.2.0-dev.test", "commit": "a" * 40}
        active = dict(build, id="candidate", state="active")
        runtime = dict(host=build, application=build, active_control=active, default_engine=active,
                       active_generations=[active])
        verify_bundled_generation(build, "candidate", build, runtime)
        for changes in [dict(host=dict(build, commit="b" * 40)), dict(application=None),
                        dict(active_control=dict(active, state="draining")),
                        dict(default_engine=dict(active, id="old")), dict(active_generations=[active, active])]:
            with self.assertRaises(AssertionError):
                verify_bundled_generation(build, "candidate", build, dict(runtime, **changes))
        with self.assertRaises(AssertionError):
            verify_bundled_generation(build, "old", build, runtime)

    def test_https_cookie_policy(self):
        original = "ir_session=owner; ir_csrf=nonce"
        headers = ["ir_session=owner; Secure; HttpOnly; SameSite=Strict", "ir_csrf=nonce; Secure; SameSite=Strict"]
        verify_https_cookies(headers, original)
        for index, old, new in [(0, "Secure", ""), (1, "Secure", ""), (0, "HttpOnly", ""),
                                (1, "Strict", "Lax"), (1, "nonce", "changed"), (0, "owner", "changed")]:
            modified = headers.copy()
            modified[index] = modified[index].replace(old, new)
            with self.assertRaises(AssertionError):
                verify_https_cookies(modified, original)

    def test_relogin_requires_new_session_and_original_identity(self):
        viewer = {"login": "migration-viewer", "password": "fixture"}
        original = "ir_session=old; ir_csrf=first"
        with mock.patch.object(urllib.request, "urlopen") as send, mock.patch(
            __name__ + ".installed_api", return_value={"user_id": "viewer-id"}
        ) as api:
            cookies = send.return_value.__enter__.return_value.headers.get_all
            cookies.return_value = ["ir_session=new", "ir_csrf=second"]
            check_viewer_relogin(8080, viewer, original, "viewer-id")
            request = send.call_args.args[0]
            self.assertFalse(request.has_header("Cookie"))
            self.assertEqual(json.loads(request.data), viewer)
            api.assert_called_once_with(8080, "ir_session=new; ir_csrf=second", "/api/user")
            with self.assertRaisesRegex(AssertionError, "original viewer"):
                check_viewer_relogin(8080, viewer, original, "other-id")
            cookies.return_value = ["ir_session=old", "ir_csrf=second"]
            with self.assertRaisesRegex(AssertionError, "reused"):
                check_viewer_relogin(8080, viewer, original, "viewer-id")

    def test_signed_out_session_must_remain_unauthenticated_without_bootstrap(self):
        cookie = "ir_session=old; ir_csrf=nonce"
        with mock.patch.object(urllib.request, "urlopen") as send:
            response = send.return_value.__enter__.return_value
            response.read.return_value = json.dumps({
                "auth_enabled": True, "authenticated": False, "needs_bootstrap": False,
            }).encode()
            assert_signed_out_session(8080, cookie)
            self.assertEqual(send.call_args.args[0].get_header("Cookie"), cookie)
            for invalid in (
                {"auth_enabled": True, "authenticated": True, "needs_bootstrap": False},
                {"auth_enabled": True, "authenticated": False, "needs_bootstrap": True},
                {"auth_enabled": False, "authenticated": False, "needs_bootstrap": False},
            ):
                response.read.return_value = json.dumps(invalid).encode()
                with self.assertRaisesRegex(AssertionError, "signed-out"):
                    assert_signed_out_session(8080, cookie)

    def test_signout_revokes_only_the_new_viewer_session(self):
        cookie = "ir_session=new; ir_csrf=nonce"
        with mock.patch(__name__ + ".login_upgrade_viewer", return_value=cookie), \
             mock.patch(__name__ + ".assert_signed_out_session") as verify, \
             mock.patch.object(urllib.request, "urlopen") as send:
            send.return_value.__enter__.return_value.status = 204
            self.assertEqual(sign_out_upgrade_viewer(8080, {"login": "viewer"}), cookie)
            request = send.call_args.args[0]
            self.assertEqual(request.get_method(), "POST")
            self.assertEqual(request.get_header("X-csrf-token"), "nonce")
            self.assertEqual(request.get_header("Cookie"), cookie)
            verify.assert_called_once_with(8080, cookie)

    def test_legacy_plugin_fixture_keeps_secret_out_of_command_arguments(self):
        with mock.patch.object(subprocess, "run") as run:
            run.return_value.returncode = 0
            fingerprints = seed_legacy_plugin_settings("fixture-container")
            args = run.call_args.args[0]
            data = run.call_args.kwargs["input"]
            values = data.splitlines(keepends=True)
            self.assertEqual(fingerprints, tuple(hashlib.sha256(v.encode()).hexdigest() for v in values))
            self.assertNotIn(json.loads(values[1])["credential"], " ".join(args))
            self.assertEqual(args[-1], legacy_plugin_scope_filename())
        with mock.patch(__name__ + ".docker") as run:
            run.return_value.returncode = 1
            with self.assertRaisesRegex(AssertionError, "private plugin settings"):
                assert_legacy_plugin_settings("fixture-container", fingerprints)


def prepare_installed_accounts(port: int, owner: str, viewer: dict) -> tuple[str, dict]:
    """Exercise completed setup and independent local RBAC on the published baseline."""
    installed_api(port, owner, "/api/setup/begin", "POST", {})
    probe = installed_api(port, owner, "/api/setup/storage-test", "POST", {})
    if probe.get("write_test") != "passed" or probe.get("durability_test") != "passed":
        raise AssertionError("RC12 setup storage probe did not verify durability")
    if installed_api(port, owner, "/api/setup/complete", "POST", {}).get("state") != "ready":
        raise AssertionError("RC12 installation did not reach ready")
    reader = installed_api(port, owner, "/api/roles", "POST", {
        "name": "Migration audit reader", "permissions": ["audit.read"],
    })
    installed_api(port, owner, "/api/users", "POST", {**viewer, "roles": ["viewer", reader["id"]]})
    viewer_cookie = login_upgrade_viewer(port, viewer)
    for cookie, preferences in (
        (owner, {"locale": "ko-KR", "theme": "dark", "timezone": "Asia/Seoul"}),
        (viewer_cookie, {"locale": "en-US", "theme": "light", "timezone": "America/Los_Angeles"}),
    ):
        if installed_api(port, cookie, "/api/user/preferences", "PUT", preferences) != preferences:
            raise AssertionError("RC12 user preferences were not persisted")
    # RC12 defaults to two workers. The first candidate boot must apply three.
    installed_api(port, owner, "/api/settings", "PUT", {"integrity": {"concurrency": 3}})
    check_integrity_setting(installed_api(port, owner, "/api/settings"), pending=True)
    return viewer_cookie, installed_accounts(port, owner, viewer_cookie)


def installed_accounts(port: int, owner: str, viewer: str) -> dict:
    if installed_api(port, owner, "/api/setup/status").get("state") != "ready":
        raise AssertionError("installed Recorder re-entered setup")
    custom = [role for role in installed_api(port, owner, "/api/roles")["roles"] if not role["built_in"]]
    if (len(custom) != 1 or custom[0]["name"] != "Migration audit reader"
            or custom[0]["permissions"] != ["audit.read"]):
        raise AssertionError("RC12 custom role was not preserved")
    accounts = {"custom_role": custom[0]}
    for cookie, role in ((owner, "owner"), (viewer, "viewer")):
        assert_authenticated_session(port, cookie)
        account = installed_api(port, cookie, "/api/user")
        expected = ["owner"] if role == "owner" else sorted(["viewer", custom[0]["id"]])
        if not account.get("user_id") or sorted(account["roles"]) != expected or account.get("status") != "active":
            raise AssertionError("invalid migrated account or role")
        preferences = installed_api(port, cookie, "/api/user/preferences")
        # The original RC12 CSRF credential must still authorize this user only.
        if installed_api(port, cookie, "/api/user/preferences", "PUT", preferences) != preferences:
            raise AssertionError("migrated session preferences changed")
        effective = installed_api(port, cookie, "/api/user/authorization")
        if effective["user_id"] != account["user_id"] or sorted(effective["roles"]) != expected:
            raise AssertionError("migrated authorization does not match the session")
        accounts[role] = (account["user_id"], account["login"], preferences, sorted(effective["permissions"]))
    if "audit.read" not in accounts["viewer"][3]:
        raise AssertionError("custom role did not grant audit access")
    # RC12's audit allowlist includes user_created but not role_created.
    # Match the original Viewer creation by stable target and actor across boots.
    created = []
    cursor = ""
    seen = set()
    while True:
        query = urllib.parse.urlencode({"limit": 500, "cursor": cursor})
        audit = installed_api(port, viewer, "/api/audit?" + query)
        created.extend(event for event in audit["items"]
                       if event["type"] == "user_created" and event.get("object_id") == accounts["viewer"][0])
        cursor = audit.get("next_cursor")
        if not cursor:
            break
        if cursor in seen:
            raise AssertionError("audit pagination repeated a cursor")
        seen.add(cursor)
    if (len(created) != 1 or not created[0].get("id") or not created[0].get("at")
            or created[0].get("actor") != {"type": "user", "user_id": accounts["owner"][0]}):
        raise AssertionError("expected one RC12 Viewer creation audit event attributed to the Owner")
    accounts["viewer_created"] = created[0]
    if len(installed_api(port, owner, "/api/users")["items"]) != 2:
        raise AssertionError("unexpected local account count")
    try:
        installed_api(port, viewer, "/api/users")
    except urllib.error.HTTPError as exc:
        if exc.code != 403:
            raise
    else:
        raise AssertionError("viewer gained user administration access")
    # A cookie for one account must not authorize the other session's CSRF token.
    mixed = owner.split(";", 1)[0] + ";" + viewer.split(";", 1)[1]
    try:
        installed_api(port, mixed, "/api/user/preferences", "PUT", accounts["owner"][2])
    except urllib.error.HTTPError as exc:
        if exc.code != 403:
            raise
    else:
        raise AssertionError("CSRF token accepted across independent sessions")
    return accounts


def verify_restored_role_revocation(port: int, owner: str, viewer: str, accounts: dict) -> None:
    """Only edit the restored, isolated copy. Reuse the original RC12 session."""
    role = accounts["custom_role"]
    installed_api(port, owner, "/api/roles/" + role["id"], "PUT", {
        "name": role["name"], "permissions": ["recording.read"],
    })
    effective = installed_api(port, viewer, "/api/user/authorization")
    if sorted(effective["permissions"]) != sorted(set(accounts["viewer"][3]) - {"audit.read"}):
        raise AssertionError("restored session did not lose exactly the withdrawn permission")
    try:
        installed_api(port, viewer, "/api/audit?limit=1")
    except urllib.error.HTTPError as exc:
        if exc.code != 403:
            raise
    else:
        raise AssertionError("restored session retained revoked audit access")


def build_diagnostic_image() -> tuple[str, str, str]:
    commit = subprocess.run(["git", "rev-parse", "HEAD"], check=True, text=True, stdout=subprocess.PIPE).stdout.strip()
    created = subprocess.run(["git", "show", "-s", "--format=%cI", commit], check=True, text=True, stdout=subprocess.PIPE).stdout.strip()
    timestamp = dt.datetime.fromisoformat(created.replace("Z", "+00:00"))
    if not commit or len(commit) != 40 or timestamp.tzinfo is None:
        raise AssertionError("diagnostic build identity is incomplete")
    version = "0.1.0-rc.10-diagnostic." + commit[:12]
    image = f"localhost/integrated-recorder-storage-diagnostic:{commit[:12]}"
    release_identity = {
        "tag": "diagnostic-" + commit[:12],
        "version": version,
        "commit": commit,
        "build_time": created,
        "channel": "prerelease",
        "source": install.REPOSITORY_SOURCE,
    }
    docker([
        "build", "--file", "Dockerfile", "--tag", image,
        "--label", f"org.opencontainers.image.source={install.REPOSITORY_SOURCE}",
        "--label", f"org.opencontainers.image.version={version}",
        "--label", f"org.opencontainers.image.revision={commit}",
        "--label", f"org.opencontainers.image.created={created}",
        "--label", "com.integrated-recorder.release-channel=prerelease",
        "--label", f"com.integrated-recorder.release-tag=diagnostic-{commit[:12]}",
        "--build-arg", f"VERSION={version}",
        "--build-arg", f"COMMIT={commit}",
        "--build-arg", f"BUILD_TIME={created}",
        "--build-arg", "RELEASE_CHANNEL=prerelease", ".",
    ])
    install.verify_image_labels(image, release_identity)
    install.verify_image_binaries(image, release_identity)
    return image, version, commit


def safe_startup_failure_class(output: str) -> str:
    """Map known startup messages to fixed codes without returning raw logs."""
    classifications = (
        ("confirm initial Recorder Engine inventory", "initial_engine_inventory_unavailable"),
        ("engine inventory endpoint is unavailable", "initial_engine_inventory_unavailable"),
        ("active runtime generation is inconsistent", "active_generation_inconsistent"),
        ("active installed release failed verification", "active_installed_release_verification"),
        ("active runtime registry does not match its signed release", "active_registry_release_mismatch"),
        ("Runtime Host storage provider catalog is unavailable", "storage_catalog_open_failed"),
        ("initialize bundled storage.local provider", "bundled_storage_initialization_failed"),
        ("active Runtime Host storage provider set is unavailable", "active_storage_provider_set_unavailable"),
        ("active Runtime Host storage provider is unavailable", "active_storage_provider_probe_failed"),
        ("Runtime Host adapter catalog is unavailable", "adapter_catalog_open_failed"),
        ("Runtime Host plugin registry state is unavailable", "plugin_registry_state_unavailable"),
        ("Runtime Host plugin source state is unavailable", "plugin_source_state_unavailable"),
    )
    for marker, classification in classifications:
        if marker in output:
            return classification
    return "not_reported"


class ArchiveMountAcceptance(unittest.TestCase):
    @unittest.skipUnless(os.environ.get("IR_RUN_ARCHIVE_MOUNT") == "1", "isolated Linux Docker only")
    def test_storage_local_restart(self) -> None:
        self.assertFalse(os.environ.get("DOCKER_HOST"), "use a local Unix socket context")
        arch = install.docker_preflight()
        requested = os.environ.get("IR_NFS_SCRATCH")
        if requested is not None:
            path = Path(requested)
            self.assertTrue(path.is_absolute() and path != Path("/") and path.resolve(strict=True) == path)
            self.assertFalse(any(c in requested for c in ',\"\n\r'))
            self.assertTrue(path.is_dir() and not any(path.iterdir()), "dedicated empty directory required")

        with tempfile.TemporaryDirectory(prefix="ir-storage-mount-") as directory:
            root = Path(directory)
            env = dict(os.environ, GOOS="linux", GOARCH=arch, CGO_ENABLED="0")
            for args in (["test", "-c", "-o", str(root / "fixture"), "./internal/storageprocess"],
                         ["build", "-trimpath", "-o", str(root / "storage.local"), "./cmd/storage-local"]):
                subprocess.run(["go", *args], check=True, env=env, cwd=Path(__file__).resolve().parents[1])
            (root / "Dockerfile").write_text("FROM scratch\nCOPY fixture storage.local /\n")
            image = docker(["build", "--quiet", directory]).stdout.strip()
            self.assertRegex(image, r"^sha256:[0-9a-f]{64}$")
            base = ["run", "--rm", "--network", "none", "--read-only", "--user", "10001:10001",
                    "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                    "--tmpfs", "/tmp:rw,nosuid,nodev,exec,size=192m,mode=1777"]
            tmpfs = ["--tmpfs", "/archive:rw,nosuid,nodev,noexec,size=32m,mode=1777"]
            command = [image, "/fixture", "-test.v", "-test.run", "^TestStorageLocalSeparateArchiveRestart$", "-test.timeout", "3m"]
            # Ensure a fallback to local storage cannot count as NFS evidence.
            negative = docker(base + tmpfs + ["-e", "IR_ARCHIVE_MOUNT_TEST=nfs"] + command, check=False)
            self.assertNotEqual(negative.returncode, 0)
            self.assertIn("archive mount filesystem does not match", negative.stdout)
            for access, mode, expected in (
                ("rw", "0555", "archive root denies test directory creation (EACCES)"),
                ("ro", "1777", "archive root is read-only (EROFS)"),
            ):
                with self.subTest(access=access, mode=mode):
                    restricted = ["--tmpfs", f"/archive:{access},nosuid,nodev,noexec,size=1m,mode={mode}"]
                    denied = docker(base + restricted + ["-e", "IR_ARCHIVE_MOUNT_TEST=tmpfs"] + command, check=False)
                    self.assertNotEqual(denied.returncode, 0)
                    self.assertIn(expected, denied.stdout)
            mount = tmpfs if requested is None else ["--mount", f"type=bind,src={requested},dst=/archive"]
            mode = "tmpfs" if requested is None else "nfs"
            if denied_path := os.environ.get("IR_NFS_DENIED"):
                self.assertIsNotNone(requested)
                self.assertEqual(Path(denied_path), path.with_name("denied"))
                self.assertEqual(Path(denied_path).resolve(strict=True), Path(denied_path))
                restricted = ["--mount", f"type=bind,src={denied_path},dst=/archive"]
                denied = docker(base + restricted + ["-e", "IR_ARCHIVE_MOUNT_TEST=nfs"] + command, check=False)
                self.assertNotEqual(denied.returncode, 0)
                self.assertIn("archive root denies test directory creation (EACCES)", denied.stdout)
                self.assertFalse(any(Path(denied_path).iterdir()))
            result = docker(base + mount + ["-e", f"IR_ARCHIVE_MOUNT_TEST={mode}"] + command)
            self.assertIn("--- PASS: TestStorageLocalSeparateArchiveRestart", result.stdout)
            if requested is not None:
                self.assertFalse(any(path.iterdir()), "test directory was not cleaned up")
            print(f"archive mount={mode} uid=10001 gid=10001 provider_restart=verified image={image}")


class DiagnosticStartupClassificationTests(unittest.TestCase):
    def test_known_bootstrap_failures_map_to_bounded_classes(self):
        cases = {
            "active installed release failed verification: /private/path": "active_installed_release_verification",
            "initialize bundled storage.local provider: storage provider initialization failed": "bundled_storage_initialization_failed",
            "Runtime Host storage provider catalog is unavailable": "storage_catalog_open_failed",
            "unclassified failure /private/path": "not_reported",
        }
        for output, expected in cases.items():
            with self.subTest(expected=expected):
                self.assertEqual(safe_startup_failure_class(output), expected)


def diagnose_rc9_state_with_diagnostic_image(
    root: Path,
    state_volume: str,
    archive: Path,
    candidate_container_id: str,
) -> str:
    """Probe an isolated clone of the restored RC9 state with instrumented code."""
    image, diagnostic_version, diagnostic_commit = build_diagnostic_image()
    clone_volume = f"{install.COMPOSE_PROJECT}-diagnostic-state-{uuid.uuid4().hex[:8]}"
    clone_archive = root / "diagnostic-cloned-recordings"
    clone_archive.mkdir()
    container_name = "ir-storage-rc9-state-diagnostic-" + uuid.uuid4().hex[:8]
    container_id = ""
    volume_created = False
    result = "container=not_started health=not_checked stage=not_reported code=not_reported"
    try:
        # Stop only the failed candidate container so the isolated acceptance
        # volume is quiescent. The enclosing installer then performs its normal
        # RC9 rollback after this diagnostic clone is removed.
        docker(["stop", "--time", "10", candidate_container_id], check=False)
        docker(["volume", "create", clone_volume])
        volume_created = True
        docker([
            "run", "--rm", "--user", "0:0", "--entrypoint", "/bin/sh",
            "--volume", f"{state_volume}:/source:ro", "--volume", f"{clone_volume}:/dest", "alpine:3.21", "-ec",
            "uid=$(stat -c %u /source); gid=$(stat -c %g /source); mode=$(stat -c %a /source); "
            "cp -a /source/. /dest/; chown \"$uid:$gid\" /dest; chmod \"$mode\" /dest",
        ])
        snapshot_output = docker([
            "run", "--rm", "--user", "0:0", "--entrypoint", "/bin/sh",
            "--volume", f"{clone_volume}:/data:ro", "alpine:3.21", "-ec",
            "cat /data/runtime/state/generations.json; printf '\\n__RELEASE_DIRS__\\n'; "
            "for d in /data/runtime/releases/release-*; do if [ -d \"$d\" ]; then basename \"$d\"; fi; done; exit 0",
        ]).stdout
        marker = "\n__RELEASE_DIRS__\n"
        snapshot_text, separator, release_text = snapshot_output.partition(marker)
        generation_state = json.loads(snapshot_text) if separator else {}
        active_id = generation_state.get("active_generation_id", "")
        active = generation_state.get("generations", {}).get(active_id, {})
        active_version = str(active.get("version", "unknown"))
        active_commit = str(active.get("commit", "unknown"))
        expected_release = "release-" + hashlib.sha256(
            (active_version + "\x00" + active_commit.lower()).encode("utf-8")
        ).hexdigest()
        release_dirs = set(release_text.splitlines())
        active_release_dir = "present" if expected_release in release_dirs else "missing"
        docker([
            "run", "--rm", "--user", "0:0", "--entrypoint", "/bin/sh",
            "--volume", f"{archive}:/source:ro", "--volume", f"{clone_archive}:/dest", "alpine:3.21", "-ec",
            "cp -a /source/. /dest/; chown -R 10001:10001 /dest",
        ])
        container_id = docker([
            "run", "-d", "--name", container_name,
            "--volume", f"{clone_volume}:/data", "--volume", f"{clone_archive}:/data/recordings", image,
        ]).stdout.strip()
        deadline = time.monotonic() + 90
        healthy = False
        state = "unknown"
        while time.monotonic() < deadline:
            state = docker(["inspect", "--format={{.State.Status}}", container_id], check=False).stdout.strip() or "unknown"
            if state != "running":
                break
            response = docker([
                "exec", container_id, "/bin/sh", "-ec", "wget -q -O- http://127.0.0.1:8080/healthz",
            ], check=False)
            if response.returncode == 0:
                try:
                    payload = json.loads(response.stdout)
                except json.JSONDecodeError:
                    payload = None
                healthy = isinstance(payload, dict) and payload.get("status") == "ok"
                if healthy:
                    break
            time.sleep(2)

        inspect_result = docker(["inspect", container_id], check=False)
        exit_code = "unknown"
        if inspect_result.returncode == 0:
            try:
                exit_code = str(json.loads(inspect_result.stdout)[0].get("State", {}).get("ExitCode", "unknown"))
            except (json.JSONDecodeError, IndexError, TypeError):
                pass
        app_logs = docker(["logs", "--tail", "100", container_id], check=False)
        combined = (app_logs.stdout or "") + (app_logs.stderr or "")
        matches = re.findall(r"stage=([a-z][a-z0-9_]{0,63}) code=([a-z][a-z0-9_]{0,63})", combined)
        stage, code = matches[-1] if matches else ("not_reported", "not_reported")
        startup_class = safe_startup_failure_class(combined)
        result = (
            f"container={state} health={'ok' if healthy else 'failed'} exit_code={exit_code} "
            f"stage={stage} code={code} startup_class={startup_class} "
            f"active_version={active_version} active_commit={active_commit} active_release_dir={active_release_dir} "
            f"image={diagnostic_version} commit={diagnostic_commit}"
        )
        return result
    finally:
        if container_id:
            docker(["rm", "--force", container_id], check=False)
        if volume_created:
            docker(["volume", "rm", clone_volume], check=False)
        if clone_archive.exists():
            docker([
                "run", "--rm", "--user", "0:0", "--entrypoint", "/bin/sh",
                "--volume", f"{root}:/acceptance", "alpine:3.21", "-ec",
                f"chown -R {os.getuid()}:{os.getgid()} /acceptance/diagnostic-cloned-recordings && chmod -R u+rwX /acceptance/diagnostic-cloned-recordings",
            ], check=False)


class OfficialRC9OfficialReleaseDockerUpgradeTests(unittest.TestCase):
    """Exercise official installer rollback, forward retry and release upgrades."""

    @unittest.skipUnless(
        os.environ.get("IR_RUN_STORAGE_UPGRADE_DOCKER_E2E") == "1",
        "requires a fresh Linux Docker runner; set IR_RUN_STORAGE_UPGRADE_DOCKER_E2E=1",
    )
    def test_official_rc9_install_target_and_pending_retry(self):
        if shutil.which("docker") is None:
            self.fail("Docker acceptance was requested but Docker is unavailable")
        project = f"ir-storage-upgrade-{uuid.uuid4().hex[:12]}"
        volume = f"{project}-state"
        with tempfile.TemporaryDirectory(prefix="ir storage upgrade acceptance ") as temp:
            root = Path(temp)
            install_dir = root / "deployment with spaces"
            archive = root / "recordings with spaces"
            archive_marker = "linux-upgrade-archive-marker"
            data_marker = "linux-upgrade-state-marker"
            target_tag = os.environ.get("IR_OFFICIAL_UPGRADE_TARGET_TAG", RC10_TAG)
            target_commit = os.environ.get("IR_EXPECTED_RELEASE_COMMIT", RC10_COMMIT)
            require_archive_fixture = os.environ.get("IR_REQUIRE_ARCHIVE_FIXTURE") == "1"
            if target_tag not in (RC10_TAG, "v0.1.0-rc.11"):
                self.fail("official upgrade acceptance only supports the RC10 baseline or the published RC11 tag")
            if target_tag == "v0.1.0-rc.11":
                checked_out_commit = subprocess.run(
                    ["git", "rev-parse", "HEAD"], check=True, text=True, stdout=subprocess.PIPE,
                ).stdout.strip()
                if not re.fullmatch(r"[0-9a-f]{40}", target_commit) or target_commit != checked_out_commit:
                    self.fail("RC11 acceptance commit must match the exact checked-out release source")
                if not require_archive_fixture:
                    self.fail("RC11 acceptance must verify a real V2 archive fixture")
            args_rc9 = install.cli_parser().parse_args([
                "--install-dir", str(install_dir), "--recordings-dir", str(archive), "--version", RC9_TAG,
            ])
            args_target = install.cli_parser().parse_args([
                "--install-dir", str(install_dir), "--upgrade", "--version", target_tag,
            ])
            with mock.patch.object(install, "COMPOSE_PROJECT", project), mock.patch.object(install, "STATE_VOLUME", volume):
                try:
                    install.install(args_rc9)
                    meta_rc9 = install.load_metadata(install_dir / "deployment.json")
                    self.assertIsNotNone(meta_rc9)
                    self.assertEqual(meta_rc9["release"]["tag"], RC9_TAG)
                    self.assertEqual(meta_rc9["release"]["commit"], RC9_COMMIT)
                    container = compose_container(install_dir)
                    rc9 = assert_running_identity(self, container, RC9_TAG, RC9_COMMIT)
                    setup = install.get_setup_status(meta_rc9["port"], meta_rc9["bind"])
                    self.assertEqual(setup["version"], RC9_TAG[1:])
                    self.assertFalse(setup["auth_disabled"])

                    inspect = json.loads(docker(["inspect", container]).stdout)[0]
                    mounts = {entry["Destination"]: entry for entry in inspect.get("Mounts", [])}
                    self.assertEqual(mounts["/data"]["Type"], "volume")
                    self.assertEqual(mounts["/data"]["Name"], volume)
                    self.assertEqual(mounts["/data/recordings"]["Type"], "bind")
                    self.assertEqual(Path(mounts["/data/recordings"]["Source"]).resolve(), archive.resolve())
                    docker([
                        "exec", "--user", f"{install.CONTAINER_UID}:{install.CONTAINER_GID}", container,
                        "/bin/sh", "-ec", f"printf archive-preserved > /data/recordings/{archive_marker}",
                    ])
                    state_marker(container, data_marker)

                    # The active generation must have a valid provider set and the
                    # immutable RC9 source image has been verified by install.py.
                    storage_set = rc9["generation"]["storage_provider_set_id"]
                    assert_storage_pin(self, container, storage_set)
                    old_tuple = (
                        rc9["generation"].get("adapter_set_id"),
                        rc9["generation"].get("storage_provider_set_id"),
                        rc9["generation"].get("storage_instance_id"),
                    )
                    self.assertTrue(all(old_tuple))
                    if require_archive_fixture:
                        run_upgrade_archive_fixture(self, container, "create", storage_set)
                    release_dirs_before = release_directories(container)
                    print(f"RC9 baseline healthy: generation={rc9['registry']['active_generation_id']} storage_set={storage_set}")

                    # Inject readiness failure after the candidate image starts.
                    # The Runtime Host may already have durably activated the
                    # image-bundled generation, so rollback is allowed only if
                    # startup failed before the injected readiness rejection.
                    original_wait_for_runtime = install.wait_for_runtime
                    rejected_candidate_readiness = False
                    candidate_startup_diagnostic = "stage=not_reported code=not_reported"

                    def reject_candidate_once(*args, **kwargs):
                        nonlocal rejected_candidate_readiness
                        if not rejected_candidate_readiness:
                            rejected_candidate_readiness = True
                            raise install.InstallError("acceptance injected readiness rejection")
                        return original_wait_for_runtime(*args, **kwargs)

                    original_run = install.run

                    def capture_candidate_startup_failure(command, *args, **kwargs):
                        nonlocal candidate_startup_diagnostic
                        argv = [str(item) for item in command]
                        is_candidate_up = str(install_dir / "compose.pending.yaml") in argv and "up" in argv
                        try:
                            return original_run(command, *args, **kwargs)
                        except install.InstallError:
                            if is_candidate_up:
                                candidate_compose = install_dir / "compose.pending.yaml"
                                logs = original_run(install.compose_command(
                                    candidate_compose, "logs", "--no-color", "--tail", "100", "archiver",
                                ), check=False)
                                ps = original_run(install.compose_command(candidate_compose, "ps", "-q", "archiver"), check=False)
                                container_id = (ps.stdout or "").strip()
                                runtime_state = "unknown"
                                health_state = "unknown"
                                health_exit = "unknown"
                                container_logs = ""
                                if container_id:
                                    inspected = original_run(["docker", "inspect", container_id], check=False)
                                    try:
                                        details = json.loads(inspected.stdout)[0]
                                        runtime_state = str(details.get("State", {}).get("Status", "unknown"))
                                        health = details.get("State", {}).get("Health") or {}
                                        health_state = str(health.get("Status", "unknown"))
                                        health_log = health.get("Log") or []
                                        if health_log:
                                            health_exit = str(health_log[-1].get("ExitCode", "unknown"))
                                    except (json.JSONDecodeError, IndexError, TypeError):
                                        pass
                                    app_logs = original_run(["docker", "logs", "--tail", "100", container_id], check=False)
                                    container_logs = (app_logs.stdout or "") + (app_logs.stderr or "")
                                combined = (logs.stdout or "") + (logs.stderr or "") + container_logs
                                matches = re.findall(r"stage=([a-z][a-z0-9_]{0,63}) code=([a-z][a-z0-9_]{0,63})", combined)
                                if matches:
                                    stage, code = matches[-1]
                                    candidate_startup_diagnostic = f"stage={stage} code={code}"
                                else:
                                    candidate_startup_diagnostic = (
                                        "stage=not_reported code=not_reported startup_class="
                                        + safe_startup_failure_class(combined)
                                    )
                                if container_id:
                                    try:
                                        cloned = diagnose_rc9_state_with_diagnostic_image(
                                            root, volume, archive, container_id,
                                        )
                                        candidate_startup_diagnostic += f"; cloned_state_probe={cloned}"
                                    except Exception:
                                        # Keep failure output bounded and do not
                                        # leak paths or raw process diagnostics.
                                        candidate_startup_diagnostic += "; cloned_state_probe=failed"
                                print(
                                    f"{target_tag} candidate Compose startup failed; container={runtime_state} "
                                    f"health={health_state} health_exit={health_exit} {candidate_startup_diagnostic}"
                                )
                            raise

                    candidate_error = None
                    with mock.patch.object(install, "run", side_effect=capture_candidate_startup_failure):
                        with mock.patch.object(install, "wait_for_runtime", side_effect=reject_candidate_once):
                            try:
                                install.install(args_target)
                            except install.InstallError as exc:
                                candidate_error = exc
                    if candidate_error is None:
                        self.fail("acceptance readiness rejection was not reached")
                    candidate_failed_before_readiness = "acceptance injected readiness rejection" not in str(candidate_error)
                    pending_path = install_dir / "deployment.pending.json"
                    pending = install.read_pending(pending_path)
                    self.assertIsNotNone(pending)
                    self.assertEqual(pending["release"]["tag"], target_tag)
                    self.assertTrue(pending.get("compose_started"))
                    self.assertTrue((install_dir / "compose.pending.yaml").is_file())

                    if candidate_failed_before_readiness:
                        generation_state = install.candidate_generation_state(
                            install_dir / "compose.pending.yaml", pending["release"],
                        )
                        if generation_state != "uncommitted":
                            self.fail(
                                f"{target_tag} candidate failed before injected readiness rejection; "
                                f"generation_state={generation_state}; installer retained the pending "
                                f"candidate to avoid an unsafe rollback; {candidate_startup_diagnostic}"
                            )

                        rollback_container = compose_container(install_dir)
                        rolled_back = assert_running_identity(self, rollback_container, RC9_TAG, RC9_COMMIT)
                        self.assertEqual(rolled_back["registry"]["active_generation_id"], rc9["registry"]["active_generation_id"])
                        self.assertEqual(install.wait_for_runtime(meta_rc9["port"], meta_rc9["release"], timeout=30, bind=meta_rc9["bind"])["version"], RC9_TAG[1:])
                        self.assertEqual(docker([
                            "exec", "--user", f"{install.CONTAINER_UID}:{install.CONTAINER_GID}", rollback_container,
                            "/bin/sh", "-ec", f"test \"$(cat /data/{data_marker})\" = preserved && test \"$(cat /data/recordings/{archive_marker})\" = archive-preserved",
                        ]).returncode, 0)
                        rollback_release_dirs = release_directories(rollback_container)
                        self.assertTrue(release_dirs_before.issubset(rollback_release_dirs))
                        if require_archive_fixture:
                            run_upgrade_archive_fixture(self, rollback_container, "verify", storage_set)
                        self.fail(
                            f"{target_tag} candidate failed before injected readiness rejection; "
                            "installer safely restored the prior image because the candidate generation "
                            f"was not active; {candidate_startup_diagnostic}"
                        )

                    pending_container = compose_container(install_dir)
                    pending_active = assert_running_identity(self, pending_container, target_tag, target_commit)
                    self.assertNotEqual(
                        pending_active["registry"]["active_generation_id"],
                        rc9["registry"]["active_generation_id"],
                        "candidate generation was not active when post-start verification failed",
                    )
                    pending_status = install.wait_for_runtime(
                        meta_rc9["port"],
                        {"version": target_tag[1:], "commit": target_commit, "channel": "prerelease"},
                        timeout=30,
                        bind=meta_rc9["bind"],
                    )
                    self.assertEqual(pending_status["version"], target_tag[1:])
                    self.assertEqual(docker([
                        "exec", "--user", f"{install.CONTAINER_UID}:{install.CONTAINER_GID}", pending_container,
                        "/bin/sh", "-ec", f"test \"$(cat /data/{data_marker})\" = preserved && test \"$(cat /data/recordings/{archive_marker})\" = archive-preserved",
                    ]).returncode, 0)
                    self.assertTrue(release_dirs_before.issubset(release_directories(pending_container)))
                    pending_tuple = (
                        pending_active["generation"].get("adapter_set_id"),
                        pending_active["generation"].get("storage_provider_set_id"),
                        pending_active["generation"].get("storage_instance_id"),
                    )
                    self.assertEqual(pending_tuple, old_tuple)
                    pending_generation_id = pending_active["registry"]["active_generation_id"]
                    if require_archive_fixture:
                        run_upgrade_archive_fixture(self, pending_container, "verify", storage_set)

                    # Official retry resumes the exact pending release identity;
                    # it neither changes application data nor stages a second
                    # generation after the candidate is already active.
                    install.install(args_target)
                    final_metadata = install.load_metadata(install_dir / "deployment.json")
                    self.assertIsNone(install.read_pending(pending_path))
                    self.assertEqual(final_metadata["release"]["tag"], target_tag)
                    self.assertEqual(final_metadata["release"]["commit"], target_commit)
                    self.assertEqual(final_metadata["release"]["channel"], "prerelease")
                    self.assertTrue(final_metadata["release"].get("manifest_identity_checked"))
                    final_container = compose_container(install_dir)
                    upgraded = assert_running_identity(self, final_container, target_tag, target_commit)
                    self.assertEqual(
                        upgraded["registry"]["active_generation_id"],
                        pending_generation_id,
                        "forward recovery replaced an already active generation",
                    )
                    target_status = install.wait_for_runtime(
                        final_metadata["port"], final_metadata["release"], timeout=30, bind=final_metadata["bind"],
                    )
                    self.assertEqual(target_status["version"], target_tag[1:])
                    self.assertFalse(target_status["auth_disabled"])
                    self.assertEqual(docker([
                        "exec", "--user", f"{install.CONTAINER_UID}:{install.CONTAINER_GID}", final_container,
                        "/bin/sh", "-ec", f"test \"$(cat /data/{data_marker})\" = preserved && test \"$(cat /data/recordings/{archive_marker})\" = archive-preserved",
                    ]).returncode, 0)
                    old_generation = upgraded["registry"]["generations"].get(rc9["registry"]["active_generation_id"])
                    if old_generation is not None:
                        self.assertEqual(old_generation["commit"], RC9_COMMIT)
                    active_tuple = (
                        upgraded["generation"].get("adapter_set_id"),
                        upgraded["generation"].get("storage_provider_set_id"),
                        upgraded["generation"].get("storage_instance_id"),
                    )
                    self.assertEqual(active_tuple, old_tuple, "application image upgrade changed immutable adapter/storage pins")
                    active_set = upgraded["generation"]["storage_provider_set_id"]
                    assert_storage_pin(self, final_container, active_set)
                    release_dirs_after = release_directories(final_container)
                    self.assertTrue(release_dirs_before.issubset(release_dirs_after))
                    if require_archive_fixture:
                        run_upgrade_archive_fixture(self, final_container, "verify", active_set)

                    # Container replacement must not stage another generation
                    # or alter provider pins; archive objects remain readable.
                    install.run(install.compose_command(
                        install_dir / "compose.yaml", "up", "-d", "--no-build", "--force-recreate",
                        "--wait", "--wait-timeout", "180", "archiver",
                    ))
                    restarted_container = compose_container(install_dir)
                    restarted = assert_running_identity(self, restarted_container, target_tag, target_commit)
                    self.assertEqual(
                        restarted["registry"]["active_generation_id"],
                        upgraded["registry"]["active_generation_id"],
                        "container recreation unexpectedly created another application generation",
                    )
                    self.assertEqual(
                        (
                            restarted["generation"].get("adapter_set_id"),
                            restarted["generation"].get("storage_provider_set_id"),
                            restarted["generation"].get("storage_instance_id"),
                        ),
                        old_tuple,
                        "container recreation changed immutable provider pins",
                    )
                    assert_storage_pin(self, restarted_container, active_set)
                    if require_archive_fixture:
                        run_upgrade_archive_fixture(self, restarted_container, "verify", active_set)
                    print(
                        f"{target_tag} upgrade healthy: runtime-host={target_tag[1:]}/{target_commit}; "
                        f"generation={restarted['registry']['active_generation_id']} storage_set={active_set}; "
                        f"archive_fixture={require_archive_fixture}"
                    )
                finally:
                    for compose_path in (install_dir / "compose.yaml", install_dir / "compose.pending.yaml"):
                        if compose_path.exists():
                            install.run(install.compose_command(compose_path, "down", "--remove-orphans"), check=False)
                    volume_info = docker(["volume", "inspect", "--format={{.Name}}", volume], check=False)
                    if volume_info.returncode == 0 and volume_info.stdout.strip() == volume:
                        docker(["volume", "rm", volume])
                    # The installer correctly gives a newly created archive
                    # directory to UID 10001. Restore only this temporary test
                    # directory so TemporaryDirectory can remove its own files.
                    if archive.exists():
                        cleanup = docker([
                            "run", "--rm", "--user", "0:0", "--entrypoint", "/bin/sh",
                            "--volume", f"{root}:/acceptance", "alpine:3.21", "-ec",
                            f"chown -R {os.getuid()}:{os.getgid()} '/acceptance/{archive.name}' && chmod -R u+rwX '/acceptance/{archive.name}'",
                        ], check=False)
                        if cleanup.returncode != 0:
                            raise AssertionError("could not restore ownership of the isolated archive test directory")


class CandidateImageBundleUpgradeDockerTests(unittest.TestCase):
    """Exercise RC9 -> source-built diagnostic image with the real installer."""

    @unittest.skipUnless(
        os.environ.get("IR_RUN_BUNDLE_UPGRADE_DOCKER_E2E") == "1",
        "requires an isolated Linux Docker runner; set IR_RUN_BUNDLE_UPGRADE_DOCKER_E2E=1",
    )
    def test_rc9_image_bundle_migrates_to_candidate_and_resumes_after_verification_retry(self):
        if shutil.which("docker") is None:
            self.fail("Docker candidate upgrade acceptance was requested but Docker is unavailable")
        candidate_commit = subprocess.run(
            ["git", "rev-parse", "HEAD"], check=True, text=True, stdout=subprocess.PIPE,
        ).stdout.strip()
        candidate_time = subprocess.run(
            ["git", "show", "-s", "--format=%cI", candidate_commit], check=True, text=True, stdout=subprocess.PIPE,
        ).stdout.strip()
        if not re.fullmatch(r"[0-9a-f]{40}", candidate_commit):
            self.fail("candidate image commit identity is invalid")
        version = "0.1.0-rc.10-diagnostic." + candidate_commit[:12]
        tag = "v" + version
        selected = {"tag_name": tag, "prerelease": True, "draft": False}
        identity = {
            "channel": "prerelease",
            "manifest_identity_checked": False,
            "manifest_signature_independently_verified": False,
        }
        release_identity = {
            "tag": tag,
            "source": install.REPOSITORY_SOURCE,
            "version": version,
            "commit": candidate_commit,
            "build_time": candidate_time,
            "channel": "prerelease",
            "architecture_manifest": "amd64",
            "manifest_identity_checked": False,
            "manifest_signature_independently_verified": False,
        }
        project = "ir-bundle-upgrade-" + uuid.uuid4().hex[:12]
        volume = project + "-state"
        with tempfile.TemporaryDirectory(prefix="ir bundle upgrade acceptance ") as temp:
            root = Path(temp)
            install_dir = root / "deployment with spaces"
            archive = root / "recordings with spaces"
            archive_marker = "candidate-archive-marker"
            state_marker = "candidate-state-marker"
            args_rc9 = install.cli_parser().parse_args([
                "--install-dir", str(install_dir), "--recordings-dir", str(archive), "--version", RC9_TAG,
            ])
            args_candidate = install.cli_parser().parse_args([
                "--install-dir", str(install_dir), "--upgrade", "--version", tag,
            ])

            def install_candidate():
                with mock.patch.object(install, "prepare_release", return_value=(selected, candidate_commit, candidate_time, identity)), \
                     mock.patch.object(install, "prepare_source", return_value=(Path.cwd().resolve(), candidate_time)):
                    install.install(args_candidate)

            with mock.patch.object(install, "COMPOSE_PROJECT", project), mock.patch.object(install, "STATE_VOLUME", volume):
                try:
                    # RC9 is installed from the exact published tag via the
                    # unmodified official release selection and source path.
                    install.install(args_rc9)
                    rc9_metadata = install.load_metadata(install_dir / "deployment.json")
                    rc9_container = compose_container(install_dir)
                    rc9 = assert_running_identity(self, rc9_container, RC9_TAG, RC9_COMMIT)
                    old_generation_id = rc9["registry"]["active_generation_id"]
                    old_tuple = (
                        rc9["generation"].get("adapter_set_id"),
                        rc9["generation"].get("storage_provider_set_id"),
                        rc9["generation"].get("storage_instance_id"),
                    )
                    self.assertTrue(all(old_tuple))
                    docker([
                        "exec", "--user", f"{install.CONTAINER_UID}:{install.CONTAINER_GID}", rc9_container,
                        "/bin/sh", "-ec", f"printf state-preserved > /data/{state_marker}; printf archive-preserved > /data/recordings/{archive_marker}",
                    ])
                    old_release_dirs = release_directories(rc9_container)

                    # Seed and verify a format-v2 archive through the real
                    # RC9 storage.local executable. The same immutable set is
                    # then used after the candidate image transition.
                    run_upgrade_archive_fixture(self, rc9_container, "create", old_tuple[1])

                    # Inject a Host startup/provenance failure before candidate
                    # activation. It must restore the known-good RC9 Compose
                    # while retaining the pending candidate for an exact retry.
                    original_run = install.run
                    preactivation_injected = False

                    def reject_before_activation(command, *args, **kwargs):
                        nonlocal preactivation_injected
                        argv = [str(item) for item in command]
                        pending_file = str(install_dir / "compose.pending.yaml")
                        is_candidate_start = pending_file in argv and "up" in argv and "archiver" in argv
                        if is_candidate_start and not preactivation_injected:
                            preactivation_injected = True
                            compose_text = (install_dir / "compose.pending.yaml").read_text(encoding="utf-8")
                            marker = f"IR_IMAGE_BUNDLE_UPGRADE_FROM_COMMIT: {json.dumps(RC9_COMMIT)}"
                            replacement = f"IR_IMAGE_BUNDLE_UPGRADE_FROM_COMMIT: {json.dumps('0' * 40)}"
                            replacements = compose_text.count(marker)
                            if replacements != 1:
                                raise AssertionError("candidate Compose did not contain one exact prior-image commit marker")
                            compose_text = compose_text.replace(marker, replacement, 1)
                            (install_dir / "compose.pending.yaml").write_text(compose_text, encoding="utf-8")
                            for index, value in enumerate(argv[:-1]):
                                if value == "--wait-timeout":
                                    argv[index + 1] = "20"
                                    break
                            return original_run(argv, *args, **kwargs)
                        return original_run(command, *args, **kwargs)

                    preactivation_error = None
                    with mock.patch.object(install, "run", side_effect=reject_before_activation):
                        try:
                            install_candidate()
                        except install.InstallError as exc:
                            preactivation_error = exc
                    self.assertTrue(preactivation_injected, "pre-activation failure injection was not reached")
                    self.assertIsNotNone(preactivation_error, "invalid prior-image provenance unexpectedly started candidate")
                    preactivation_pending = install.read_pending(install_dir / "deployment.pending.json")
                    self.assertIsNotNone(preactivation_pending)
                    self.assertEqual(preactivation_pending["release"]["commit"], candidate_commit)
                    rolled_back_container = compose_container(install_dir)
                    rolled_back = assert_running_identity(self, rolled_back_container, RC9_TAG, RC9_COMMIT)
                    self.assertEqual(rolled_back["registry"]["active_generation_id"], old_generation_id)
                    self.assertEqual(rolled_back["generation"]["storage_provider_set_id"], old_tuple[1])
                    self.assertTrue(old_release_dirs.issubset(release_directories(rolled_back_container)))

                    # The pre-activation rollback preserved canonical archive
                    # content and the pending retry will upgrade the same bytes.
                    run_upgrade_archive_fixture(self, rolled_back_container, "verify", old_tuple[1])

                    # Exercise a later pre-activation boundary as well: let
                    # the candidate Host verify provenance, then make its
                    # bundled Engine exit before readiness. Startup may fail
                    # before a staged generation is durably published. If a
                    # failed candidate is recorded, the restored Host may
                    # retire it when it has no leases; the durable active
                    # pointer and its provider pins must remain unchanged.
                    original_run = install.run
                    staged_failure_injected = False

                    def fail_candidate_engine_before_activation(command, *args, **kwargs):
                        nonlocal staged_failure_injected
                        argv = [str(item) for item in command]
                        pending_file = str(install_dir / "compose.pending.yaml")
                        is_candidate_start = pending_file in argv and "up" in argv and "archiver" in argv
                        if is_candidate_start and not staged_failure_injected:
                            staged_failure_injected = True
                            original_run(install.compose_command(
                                install_dir / "compose.pending.yaml", "create", "--force-recreate", "archiver",
                            ), check=False)
                            container = original_run(install.compose_command(
                                install_dir / "compose.pending.yaml", "ps", "-aq", "archiver",
                            ), check=False).stdout.strip()
                            if not container:
                                raise AssertionError("candidate container was not created for staged failure injection")
                            with tempfile.NamedTemporaryFile("w", encoding="utf-8", delete=False) as engine:
                                engine.write("#!/bin/sh\nexit 42\n")
                                engine_path = Path(engine.name)
                            engine_path.chmod(0o755)
                            try:
                                docker(["cp", str(engine_path), f"{container}:/opt/integrated-recorder/initial/recorder-engine"])
                            finally:
                                engine_path.unlink(missing_ok=True)
                            for index, value in enumerate(argv[:-1]):
                                if value == "--wait-timeout":
                                    argv[index + 1] = "30"
                                    break
                            return original_run(argv, *args, **kwargs)
                        return original_run(command, *args, **kwargs)

                    staged_failure = None
                    with mock.patch.object(install, "run", side_effect=fail_candidate_engine_before_activation):
                        try:
                            install_candidate()
                        except install.InstallError as exc:
                            staged_failure = exc
                    self.assertTrue(staged_failure_injected, "staged Engine failure injection was not reached")
                    self.assertIsNotNone(staged_failure, "candidate Engine failure unexpectedly passed readiness")
                    staged_pending = install.read_pending(install_dir / "deployment.pending.json")
                    self.assertIsNotNone(staged_pending)
                    self.assertEqual(staged_pending["release"]["commit"], candidate_commit)
                    staged_rollback_container = compose_container(install_dir)
                    staged_rollback = assert_running_identity(self, staged_rollback_container, RC9_TAG, RC9_COMMIT)
                    self.assertEqual(staged_rollback["registry"]["active_generation_id"], old_generation_id)
                    self.assertEqual(staged_rollback["registry"].get("staged_generation_id", ""), "")
                    candidate_generations = [
                        generation for generation in staged_rollback["registry"]["generations"].values()
                        if generation.get("version") == version and generation.get("commit", "").lower() == candidate_commit.lower()
                    ]
                    self.assertTrue(
                        all(generation.get("state") in ("failed", "retired") for generation in candidate_generations),
                        "pre-activation candidate unexpectedly became active or remained staged",
                    )
                    candidate_ids = {generation.get("id") for generation in candidate_generations}
                    self.assertFalse(
                        any(
                            lease.get("engine_generation") in candidate_ids
                            for lease in staged_rollback["registry"].get("leases", {}).values()
                        ),
                        "failed pre-activation candidate unexpectedly owns a Recording lease",
                    )
                    self.assertEqual(staged_rollback["generation"]["storage_provider_set_id"], old_tuple[1])
                    run_upgrade_archive_fixture(self, staged_rollback_container, "verify", old_tuple[1])

                    # Fail installer-level acceptance only after the candidate
                    # Host has made its generation activation durable. The
                    # installer must not start RC9 against RC10 registry state.
                    original_wait = install.wait_for_runtime
                    rejected_once = False

                    def reject_once(*args, **kwargs):
                        nonlocal rejected_once
                        if not rejected_once:
                            rejected_once = True
                            raise install.InstallError("acceptance injected post-activation verification rejection")
                        return original_wait(*args, **kwargs)

                    candidate_error = None
                    with mock.patch.object(install, "wait_for_runtime", side_effect=reject_once):
                        try:
                            install_candidate()
                        except install.InstallError as exc:
                            candidate_error = exc
                    self.assertIsNotNone(candidate_error)
                    if "post-activation verification rejection" not in str(candidate_error):
                        # Compose's --wait can fail before the installer's HTTP
                        # readiness probe runs. Preserve sanitized container
                        # evidence before the isolated project is torn down so
                        # a startup/health regression is distinguishable from
                        # the deliberate post-activation retry injection.
                        container = install.run(
                            install.compose_command(install_dir / "compose.pending.yaml", "ps", "-q", "archiver"),
                            check=False,
                        ).stdout.strip()
                        if container:
                            inspect = docker(["inspect", "--format={{json .State}}", container], check=False)
                            logs = docker(["logs", "--tail", "120", container], check=False)
                            print("Candidate container state before retry:", (inspect.stdout or inspect.stderr or "unavailable")[:12000])
                            print("Candidate Runtime Host logs before retry:", ((logs.stdout or "") + (logs.stderr or ""))[-20000:])
                        self.fail(f"candidate did not reach the intended post-activation verification hook: {candidate_error}")
                    pending_path = install_dir / "deployment.pending.json"
                    pending = install.read_pending(pending_path)
                    self.assertIsNotNone(pending)
                    self.assertEqual(pending["release"]["commit"], candidate_commit)
                    self.assertEqual(pending["bundle_upgrade_from"], {"version": RC9_TAG[1:], "commit": RC9_COMMIT})
                    pending_compose = install_dir / "compose.pending.yaml"
                    self.assertIn("IR_IMAGE_BUNDLE_UPGRADE_FROM_VERSION", pending_compose.read_text(encoding="utf-8"))

                    candidate_container = compose_container(install_dir)
                    upgraded = assert_running_identity(self, candidate_container, tag, candidate_commit)
                    run_upgrade_archive_fixture(self, candidate_container, "verify", old_tuple[1])
                    self.assertNotEqual(upgraded["registry"]["active_generation_id"], old_generation_id)
                    old = upgraded["registry"]["generations"].get(old_generation_id)
                    self.assertIsNotNone(old)
                    self.assertEqual(old["version"], RC9_TAG[1:])
                    self.assertEqual(old["commit"], RC9_COMMIT)
                    self.assertEqual(old["state"], "draining")
                    self.assertTrue(old.get("engine_dormant"), "lease-free RC9 source Engine was not marked dormant")
                    self.assertFalse(
                        any(lease.get("engine_generation") == old_generation_id for lease in upgraded["registry"].get("leases", {}).values()),
                        "RC9 source unexpectedly retains a Recording lease",
                    )
                    new_tuple = (
                        upgraded["generation"].get("adapter_set_id"),
                        upgraded["generation"].get("storage_provider_set_id"),
                        upgraded["generation"].get("storage_instance_id"),
                    )
                    self.assertEqual(new_tuple, old_tuple)
                    self.assertTrue(old_release_dirs.issubset(release_directories(candidate_container)))
                    self.assertEqual(docker([
                        "exec", "--user", f"{install.CONTAINER_UID}:{install.CONTAINER_GID}", candidate_container,
                        "/bin/sh", "-ec", f"test \"$(cat /data/{state_marker})\" = state-preserved && test \"$(cat /data/recordings/{archive_marker})\" = archive-preserved",
                    ]).returncode, 0)

                    # Retrying the same pending candidate verifies forward
                    # recovery: it reuses the activated generation, removes the
                    # one-shot legacy hint, and preserves both mounted stores.
                    install_candidate()
                    final_metadata = install.load_metadata(install_dir / "deployment.json")
                    self.assertIsNone(install.read_pending(pending_path))
                    self.assertEqual(final_metadata["release"]["version"], version)
                    final_compose = (install_dir / "compose.yaml").read_text(encoding="utf-8")
                    self.assertNotIn("IR_IMAGE_BUNDLE_UPGRADE_FROM_", final_compose)
                    final_container = compose_container(install_dir)
                    final = assert_running_identity(self, final_container, tag, candidate_commit)
                    self.assertEqual(final["registry"]["active_generation_id"], upgraded["registry"]["active_generation_id"])
                    self.assertEqual(install.wait_for_runtime(final_metadata["port"], final_metadata["release"], timeout=30, bind=final_metadata["bind"])["version"], version)
                    self.assertEqual(docker([
                        "exec", "--user", f"{install.CONTAINER_UID}:{install.CONTAINER_GID}", final_container,
                        "/bin/sh", "-ec", f"printf restart-probe > /data/restart-probe && test \"$(cat /data/{state_marker})\" = state-preserved && test \"$(cat /data/recordings/{archive_marker})\" = archive-preserved",
                    ]).returncode, 0)
                    try:
                        install.run(install.compose_command(install_dir / "compose.yaml", "up", "-d", "--no-build", "--force-recreate", "--wait", "--wait-timeout", "180", "archiver"))
                    except install.InstallError:
                        failed_container = compose_container(install_dir)
                        inspect = docker(["inspect", failed_container]).stdout
                        try:
                            container_state = json.loads(inspect)[0].get("State", {})
                        except (json.JSONDecodeError, IndexError, TypeError):
                            container_state = {}
                        # The Host may be in Docker's restart loop, so do not
                        # depend on docker exec into the failing container.
                        # Read only the isolated named volume from a helper
                        # container and capture Host logs directly.
                        registry_probe = docker([
                            "run", "--rm", "--volume", f"{volume}:/data:ro", "alpine:3.21",
                            "cat", "/data/runtime/state/generations.json",
                        ], check=False)
                        try:
                            failed_registry = json.loads(registry_probe.stdout) if registry_probe.returncode == 0 else {}
                        except json.JSONDecodeError:
                            failed_registry = {}
                        generation_summary = {
                            key: {
                                "version": value.get("version"),
                                "state": value.get("state"),
                                "engine_dormant": value.get("engine_dormant", False),
                            }
                            for key, value in failed_registry.get("generations", {}).items()
                        }
                        failure_logs = docker(["logs", "--tail", "120", failed_container], check=False)
                        combined_logs = (failure_logs.stdout or "") + (failure_logs.stderr or "")
                        matches = re.findall(r"stage=([a-z][a-z0-9_]{0,63}) code=([a-z][a-z0-9_]{0,63})", combined_logs)
                        stage, code = matches[-1] if matches else ("not_reported", "not_reported")
                        print(
                            "Candidate restart failed: "
                            f"container={container_state.get('Status', 'unknown')} "
                            f"health={(container_state.get('Health') or {}).get('Status', 'unknown')} "
                            f"startup_class={safe_startup_failure_class(combined_logs)} "
                            f"stage={stage} code={code} "
                            f"active_generation={failed_registry.get('active_generation_id', 'unknown')} "
                            f"generations={json.dumps(generation_summary, sort_keys=True)} "
                            f"lease_count={len(failed_registry.get('leases', {}))}"
                        )
                        raise
                    restarted = compose_container(install_dir)
                    restarted_status = assert_running_identity(self, restarted, tag, candidate_commit)
                    restarted_registry = restarted_status["registry"]
                    restarted_generation_id = restarted_registry["active_generation_id"]
                    self.assertEqual(restarted_registry.get("staged_generation_id", ""), "")
                    self.assertEqual(restarted_registry.get("activation_previous_generation_id", ""), "")
                    self.assertEqual(restarted_generation_id, final["registry"]["active_generation_id"])
                    self.assertEqual(
                        (
                            restarted_status["generation"].get("adapter_set_id"),
                            restarted_status["generation"].get("storage_provider_set_id"),
                            restarted_status["generation"].get("storage_instance_id"),
                        ),
                        new_tuple,
                        "same-image restart changed the active generation's immutable provider pins",
                    )
                    assert_storage_pin(self, restarted, new_tuple[1])
                    self.assertEqual(install.wait_for_runtime(final_metadata["port"], final_metadata["release"], timeout=30, bind=final_metadata["bind"])["version"], version)

                    # A second recreation must reuse the same active generation
                    # and provider tuple rather than stage repeatedly.
                    install.run(install.compose_command(install_dir / "compose.yaml", "up", "-d", "--no-build", "--force-recreate", "--wait", "--wait-timeout", "180", "archiver"))
                    stable_container = compose_container(install_dir)
                    stable_status = assert_running_identity(self, stable_container, tag, candidate_commit)
                    run_upgrade_archive_fixture(self, stable_container, "verify", old_tuple[1])
                    self.assertEqual(stable_status["registry"]["active_generation_id"], restarted_generation_id)
                    self.assertEqual(stable_status["generation"]["storage_provider_set_id"], restarted_status["generation"]["storage_provider_set_id"])
                    self.assertEqual(stable_status["generation"]["storage_instance_id"], new_tuple[2])
                    assert_storage_pin(self, stable_container, stable_status["generation"]["storage_provider_set_id"])
                    self.assertEqual(docker([
                        "exec", "--user", f"{install.CONTAINER_UID}:{install.CONTAINER_GID}", stable_container,
                        "/bin/sh", "-ec", f"test \"$(cat /data/{state_marker})\" = state-preserved && test \"$(cat /data/recordings/{archive_marker})\" = archive-preserved",
                    ]).returncode, 0)
                    print(
                        "Candidate Docker image upgrade PASS: "
                        f"runtime-host={version}/{candidate_commit}; active-generation={stable_status['registry']['active_generation_id']}; "
                        f"RC9-generation-retained={old_generation_id}; adapter/storage pins preserved across restarts"
                    )
                finally:
                    for compose_path in (install_dir / "compose.yaml", install_dir / "compose.pending.yaml"):
                        if compose_path.exists():
                            install.run(install.compose_command(compose_path, "down", "--remove-orphans"), check=False)
                    volume_info = docker(["volume", "inspect", "--format={{.Name}}", volume], check=False)
                    if volume_info.returncode == 0 and volume_info.stdout.strip() == volume:
                        docker(["volume", "rm", volume])
                    if archive.exists():
                        cleanup = docker([
                            "run", "--rm", "--user", "0:0", "--entrypoint", "/bin/sh",
                            "--volume", f"{root}:/acceptance", "alpine:3.21", "-ec",
                            f"chown -R {os.getuid()}:{os.getgid()} '/acceptance/{archive.name}' && chmod -R u+rwX '/acceptance/{archive.name}'",
                        ], check=False)
                        if cleanup.returncode != 0:
                            raise AssertionError("could not restore ownership of the isolated candidate archive")


class RC12ToV020CandidateDockerTests(unittest.TestCase):
    """Exercise an installed RC12 data volume across a v0.2 candidate image."""

    def check_provider_quota(self, port, owner, saved, effective):
        state = installed_api(int(port), owner, "/api/settings")
        check_integrity_setting(state, pending=False)
        self.assertEqual(state["settings"]["replication"]["provider_capacity_bytes"], saved)
        self.assertEqual(state["effective_replication"]["provider_capacity_bytes"], effective)
        self.assertEqual(state["max_provider_capacity_bytes"], str(1 << 50))
        self.assertEqual("replication.provider_capacity_bytes" in state["restart_required"], saved != effective)

    def check_node_key(self, container, port, owner, expected):
        # Never read the private key out of the container, even in a fixture.
        status = installed_api(int(port), owner, "/api/node-identity/status")
        self.assertTrue(status.get("created"))
        self.assertEqual(set(status["node"]), {"node_id", "public_key"})
        self.assertEqual(status["node"], expected)
        docker(["exec", container, "sh", "-ec",
                'key=/data/security/node-key-v1.json; test -f "$key" && test ! -L "$key" && '
                'test "$(stat -c %u:%g:%a "$key")" = 10001:10001:600'])

    def assert_offline_restore(self, original, metadata, generation_id, pins, accounts, owner, viewer, node, certificate, signed_out, plugin_settings):
        """Restore a stopped disposable fixture into independent state and media storage."""
        source_project = install.COMPOSE_PROJECT
        self.assertRegex(source_project, r"^ir-rc12-v020-[0-9a-f]{12}$")
        self.assertEqual(install.STATE_VOLUME, source_project + "-state")
        self.assertEqual(metadata["state_volume"], install.STATE_VOLUME)
        source = Path(metadata["recordings_dir"])
        self.assertEqual(source, original.parent / "recordings with spaces")
        self.assertEqual(Path(metadata["peer_ice"]["turn_secret_file"]), original.parent / "relay fixture")
        self.assertEqual(metadata["compose_project"], source_project)
        self.assertNotIn("bundle_upgrade_from", metadata)
        project = "ir-restore-" + uuid.uuid4().hex
        volume = project + "-state"
        target = original.parent / project
        target.mkdir(mode=0o700)
        archive = target / "restored recordings"
        archive.mkdir(mode=0o700)
        secret = target / "restored relay secret"
        secret.touch(mode=0o600)
        compose = target / "compose.yaml"
        restored = dict(metadata, recordings_dir=str(archive), compose_project=project, state_volume=volume,
                        peer_ice=dict(metadata["peer_ice"], turn_secret_file=str(secret)))

        # Never let two copies of the same Node identity run concurrently.
        source_id = compose_container(original)
        install.run(install.compose_command(original / "compose.yaml", "stop", "archiver"))
        self.assertEqual(docker(["inspect", "--format={{.State.Status}}", source_id]).stdout.strip(), "exited")
        docker(["volume", "create", "--label", f"com.docker.compose.project={project}",
                "--label", "com.docker.compose.volume=application-state", volume])
        try:
            # Preserve numeric owners, private modes, dotfiles and provider markers.
            # The source mounts are read-only. No archive or secrets leave this runner.
            docker([
                "run", "--rm", "--network", "none", "--user", "0:0",
                "-v", f"{install.STATE_VOLUME}:/state:ro", "-v", f"{source}:/media-src:ro",
                "-v", f"{metadata['peer_ice']['turn_secret_file']}:/relay-src:ro",
                "-v", f"{volume}:/restored", "-v", f"{archive}:/media-dst", "-v", f"{secret}:/relay-dst",
                "alpine:3.21", "sh", "-ec",
                "set -o pipefail; "
                "tar -C /state -cf - . | tar -C /restored -xpf -; "
                "tar -C /media-src -cf - . | tar -C /media-dst -xpf -; "
                "cat /relay-src >/relay-dst; chown 10001:10001 /relay-dst; chmod 400 /relay-dst; "
                "cmp /relay-src /relay-dst; "
                # Check extraction before startup can recreate or chmod anything.
                # The host recording root may already have an installer-approved mode.
                """
                attrs() { stat -c '%u:%g:%a' "$1"; }
                test "$(attrs /media-src)" = "$(attrs /media-dst)"
                test "$(attrs /state)" = "$(attrs /restored)"
                cipher=/restored/replication/ciphertext
                copies=/media-dst/.ir-restored-copies
                for dir in "$cipher" "$cipher/key-envelopes" "$copies" "$copies/copies"; do
                    test -d "$dir" && test ! -L "$dir" || exit 1
                    test "$(attrs "$dir")" = 10001:10001:700
                done
                for file in /restored/security/node-key-v1.json "$cipher"/key-envelopes/*/*/1.json; do
                    test -f "$file" && test ! -L "$file" || exit 1
                    test "$(attrs "$file")" = 10001:10001:600
                done
                test "$(attrs /relay-dst)" = 10001:10001:400
                """,
            ])
            with mock.patch.object(install, "COMPOSE_PROJECT", project), mock.patch.object(install, "STATE_VOLUME", volume):
                install.write_compose(compose, restored)
                install.run(install.compose_command(compose, "up", "-d", "--no-build", "--wait",
                                                    "--wait-timeout", "180", "archiver"))
                container = compose_container(target)
                mounts = {item["Destination"]: item for item in json.loads(
                    docker(["inspect", "--format", "{{json .Mounts}}", container]).stdout)}
                self.assertEqual(mounts["/data"]["Name"], volume)
                self.assertEqual(mounts["/data/recordings"]["Source"], str(archive))
                self.assertEqual(mounts[install.CONTAINER_TURN_SECRET_FILE]["Source"], str(secret))
                self.assertFalse(mounts[install.CONTAINER_TURN_SECRET_FILE]["RW"])
                release = restored["release"]
                status = assert_running_identity(self, container, release["tag"], release["commit"])
                self.assertEqual(status["registry"]["active_generation_id"], generation_id)
                self.assertEqual(generation_pins(status["generation"]), pins)
                self.assertEqual(installed_accounts(int(restored["port"]), owner, viewer), accounts)
                assert_signed_out_session(int(restored["port"]), signed_out)
                assert_legacy_plugin_settings(container, plugin_settings)
                check_pinned_https(container, restored, owner, certificate, generation_id)
                self.check_node_key(container, restored["port"], owner, node)
                self.check_provider_quota(restored["port"], owner, "1048576", "1048576")
                docker(["exec", container, "sh", "-ec",
                        'test "$(id -u):$(id -g)" = 10001:10001 && '
                        'test "$(cat /data/rc12-v020-state-marker)" = state-preserved && '
                        'test "$(cat /data/recordings/rc12-v020-archive-marker)" = archive-preserved'])
                assert_storage_pin(self, container, pins[1])
                run_upgrade_archive_fixture(self, container, "verify", pins[1])
                run_upgrade_recovery_fixture(self, container, "verify")
                verify_restored_role_revocation(int(restored["port"]), owner, viewer, accounts)
                check_upgrade_vod(self, int(restored["port"]), viewer)
                docker(["exec", container, "/opt/integrated-recorder/initial/control-plane", "--check-peer-turn"])
                # Only on the detached restore, after verifying original leaf continuity.
                changed = installed_api(int(restored["port"]), owner, "/api/runtime/https", "PUT",
                                        {"hosts": ["127.0.0.1"], "redirect_http": True})
                self.assertTrue(changed["redirect_active"])
                with self.assertRaises(install._RuntimeRedirect) as redirected:
                    install.get_setup_status(int(restored["port"]), restored["bind"])
                self.assertEqual(redirected.exception.location,
                                 f"https://127.0.0.1:{restored['https_port']}/api/setup/status")
                self.assertEqual(install.wait_for_runtime(
                    int(restored["port"]), release, timeout=30, bind=restored["bind"],
                    compose_file=compose, https_port=int(restored["https_port"]),
                )["state"], "ready")
                print("Offline restore PASS: volume, archive, pins, sessions, relay, HTTPS certificate and 307 readiness")
        finally:
            if compose.exists():
                docker(["compose", "--project-name", project, "--file", str(compose), "down"])
            docker(["volume", "rm", volume])
            docker(["run", "--rm", "--network", "none", "-v", f"{archive}:/copy", "alpine:3.21",
                    "sh", "-ec", f"chown -R {os.getuid()}:{os.getgid()} /copy && chmod -R u+rwX /copy"])

    @unittest.skipUnless(
        os.environ.get("IR_RUN_RC12_V020_DOCKER_E2E") == "1",
        "requires an isolated Linux Docker runner; set IR_RUN_RC12_V020_DOCKER_E2E=1",
    )
    def test_rc12_install_migrates_to_v020_candidate_and_restarts_idempotently(self):
        if shutil.which("docker") is None:
            self.fail("RC12-to-v0.2 Docker acceptance was requested but Docker is unavailable")
        candidate_commit = subprocess.run(
            ["git", "rev-parse", "HEAD"], check=True, text=True, stdout=subprocess.PIPE,
        ).stdout.strip()
        candidate_time = subprocess.run(
            ["git", "show", "-s", "--format=%cI", candidate_commit], check=True, text=True,
            stdout=subprocess.PIPE,
        ).stdout.strip()
        if not re.fullmatch(r"[0-9a-f]{40}", candidate_commit) or candidate_commit == RC12_COMMIT:
            self.fail("candidate image must have a distinct, exact source commit")
        version = "0.2.0-dev." + candidate_commit[:12]
        tag = "v" + version
        selected = {"tag_name": tag, "prerelease": True, "draft": False}
        identity = {
            "channel": "prerelease", "manifest_identity_checked": False,
            "manifest_signature_independently_verified": False,
        }
        project = "ir-rc12-v020-" + uuid.uuid4().hex[:12]
        volume = project + "-state"
        with tempfile.TemporaryDirectory(prefix="ir rc12 v020 acceptance ", ignore_cleanup_errors=True) as temp:
            root = Path(temp)
            install_dir = root / "deployment with spaces"
            archive = root / "recordings with spaces"
            state_marker = "rc12-v020-state-marker"
            archive_marker = "rc12-v020-archive-marker"
            args_rc12 = install.cli_parser().parse_args([
                "--install-dir", str(install_dir), "--recordings-dir", str(archive),
                "--version", RC12_TAG,
            ])
            args_candidate = install.cli_parser().parse_args([
                "--install-dir", str(install_dir), "--upgrade", "--version", tag,
            ])

            # No reachable external authority is required for local operation.
            # These public fixture pins and reserved origins are isolated to this runner.
            network = {
                "discovery": ["https://d1.invalid", "https://d2.invalid"],
                "threshold": 2,
                "witnesses": [
                    {"url": f"https://w{i}.invalid",
                     "public_key": base64.urlsafe_b64encode(os.urandom(32)).decode().rstrip("=")}
                    for i in range(3)
                ],
            }
            config_path = root / "public pins.json"
            config_path.write_text(json.dumps(network), encoding="utf-8")
            args_candidate.identity_network_config = str(config_path)

            # A non-root installer must not need access to the contents of
            # the service UID's secret. Only this temporary file is mounted.
            secret_path = root / "relay fixture"
            secret_path.write_bytes(os.urandom(32).hex().encode())
            secret_path.chmod(0o400)
            args_candidate.peer_turn_urls = "turn:relay.invalid:3478?transport=udp"
            args_candidate.peer_turn_secret_file = str(secret_path)

            def check_network(container_id, deployment):
                self.assertEqual(deployment.get("identity_network"), network)
                self.assertEqual(deployment["peer_ice"]["turn_secret_file"], str(secret_path.resolve()))
                mounts = json.loads(docker(["inspect", "--format", "{{json .Mounts}}", container_id]).stdout)
                secret_mounts = [mount for mount in mounts if mount["Destination"] == install.CONTAINER_TURN_SECRET_FILE]
                self.assertEqual(len(secret_mounts), 1)
                self.assertFalse(secret_mounts[0]["RW"])
                self.assertEqual(secret_mounts[0]["Source"], str(secret_path.resolve()))
                docker(["exec", container_id, "/opt/integrated-recorder/initial/control-plane", "--check-peer-turn"])
                for key, expected in (
                    ("IR_DISCOVERY_PROVIDERS", ",".join(network["discovery"])),
                    ("IR_IDENTITY_WITNESS_CONFIG", {k: network[k] for k in ("threshold", "witnesses")}),
                ):
                    value = docker(["exec", container_id, "printenv", key]).stdout.strip()
                    self.assertEqual(json.loads(value) if isinstance(expected, dict) else value, expected)

            def install_candidate():
                with mock.patch.object(
                    install, "prepare_release",
                    return_value=(selected, candidate_commit, candidate_time, identity),
                ), mock.patch.object(
                    install, "prepare_source", return_value=(Path.cwd().resolve(), candidate_time),
                ):
                    install.install(args_candidate)

            with mock.patch.object(install, "COMPOSE_PROJECT", project), mock.patch.object(install, "STATE_VOLUME", volume):
                try:
                    # The baseline is selected from the published RC12 release
                    # and built by the unmodified installer source path.
                    install.install(args_rc12)
                    baseline_metadata = install.load_metadata(install_dir / "deployment.json")
                    self.assertEqual(baseline_metadata["release"]["tag"], RC12_TAG)
                    self.assertEqual(baseline_metadata["release"]["commit"], RC12_COMMIT)
                    baseline_container = compose_container(install_dir)
                    baseline = assert_running_identity(self, baseline_container, RC12_TAG, RC12_COMMIT)
                    image = docker(["inspect", "--format", "{{.Image}}", baseline_container]).stdout.strip()
                    docker(["run", "--rm", "--network", "none", "--user", "0:0", "--entrypoint", "/bin/chown",
                            "--volume", f"{secret_path}:/fixture", image, "10001:10001", "/fixture"])
                    self.assertEqual(secret_path.stat().st_uid, 10001)
                    self.assertEqual(secret_path.stat().st_mode & 0o777, 0o400)
                    baseline_generation_id = baseline["registry"]["active_generation_id"]
                    baseline_pins = tuple(
                        baseline["generation"].get(key)
                        for key in ("adapter_set_id", "storage_provider_set_id", "storage_instance_id")
                    )
                    self.assertTrue(all(baseline_pins), "RC12 active generation is missing immutable provider pins")
                    docker([
                        "exec", "--user", f"{install.CONTAINER_UID}:{install.CONTAINER_GID}", baseline_container,
                        "/bin/sh", "-ec",
                        f"printf state-preserved > /data/{state_marker}; printf archive-preserved > /data/recordings/{archive_marker}",
                    ])
                    owner_cookie = bootstrap_and_capture_session(int(baseline_metadata["port"]))
                    viewer = {"login": "migration-viewer", "password": uuid.uuid4().hex}
                    viewer_cookie, accounts = prepare_installed_accounts(int(baseline_metadata["port"]), owner_cookie, viewer)
                    signed_out = sign_out_upgrade_viewer(int(baseline_metadata["port"]), viewer)
                    plugin_settings = seed_legacy_plugin_settings(baseline_container)
                    assert_legacy_plugin_settings(baseline_container, plugin_settings)
                    if signed_out.split(";", 1)[0] == viewer_cookie.split(";", 1)[0]:
                        self.fail("RC12 reused the active Viewer session")
                    installed_api(int(baseline_metadata["port"]), owner_cookie, "/api/runtime/https", "PUT",
                                  {"hosts": ["127.0.0.1"], "redirect_http": False})
                    # Anonymous first contact only on the runner's isolated loopback port.
                    tls_address = ("127.0.0.1", int(baseline_metadata["https_port"]))
                    certificate = ssl.get_server_certificate(tls_address, **({"timeout": 10} if sys.version_info >= (3, 10) else {}))
                    check_pinned_https(baseline_container, baseline_metadata, owner_cookie, certificate, baseline_generation_id)
                    run_upgrade_archive_fixture(self, baseline_container, "create", baseline_pins[1])
                    check_upgrade_vod(self, int(baseline_metadata["port"]), viewer_cookie)
                    before_release_dirs = release_directories(baseline_container)

                    # Ready installations may reconcile plugins while the next image
                    # builds. Take the actual source tuple immediately before Compose
                    # replaces RC12, rather than assuming setup's first generation.
                    original_run = install.run
                    first_activation = None
                    previous_hls = None

                    def observe_replacement(command, *args, **kwargs):
                        nonlocal first_activation, previous_hls
                        if str(install_dir / "compose.pending.yaml") not in command or "up" not in command:
                            return original_run(command, *args, **kwargs)
                        source = assert_running_identity(self, baseline_container, RC12_TAG, RC12_COMMIT)
                        self.assertEqual(source["registry"]["active_generation_id"], baseline_generation_id)
                        self.assertEqual(generation_pins(source["generation"]), baseline_pins)
                        previous_hls = bundled_hls_digest(self, baseline_container, baseline_pins[0])
                        stopped = threading.Event()
                        with ThreadPoolExecutor(max_workers=1) as observer:
                            future = observer.submit(observe_first_activation, project, baseline_container, stopped)
                            try:
                                result = original_run(command, *args, **kwargs)
                            finally:
                                stopped.set()
                            first_activation = future.result()
                            return result

                    # Install a distinct development candidate from this exact
                    # checkout; it is not represented as a published release.
                    # Compose --wait has succeeded, but deployment.json is
                    # still RC12. Reject only the final installer verification.
                    with mock.patch.object(
                        install, "wait_for_runtime",
                        side_effect=install.InstallError("RC12 migration verification fault"),
                    ), mock.patch.object(install, "run", side_effect=observe_replacement):
                        with self.assertRaisesRegex(install.InstallError, "RC12 migration verification fault"):
                            install_candidate()
                    pending = install.read_pending(install_dir / "deployment.pending.json")
                    self.assertIsNotNone(pending)
                    self.assertTrue(pending["compose_started"])
                    self.assertEqual(pending["release"]["commit"], candidate_commit)
                    self.assertEqual(install.load_metadata(install_dir / "deployment.json"), baseline_metadata)
                    pending_container = compose_container(install_dir)
                    assert_signed_out_session(int(baseline_metadata["port"]), signed_out)
                    assert_legacy_plugin_settings(pending_container, plugin_settings)
                    activated = assert_running_identity(self, pending_container, tag, candidate_commit)
                    self.assertIsNotNone(first_activation)
                    first_id = first_activation["active_generation_id"]
                    first = first_activation["generations"][first_id]
                    self.assertEqual(first_activation.get("previous_generation_id"), baseline_generation_id)
                    previous = first_activation["generations"][baseline_generation_id]
                    self.assertEqual((previous["version"], previous["commit"], previous["state"]),
                                     (RC12_TAG[1:], RC12_COMMIT, "draining"))
                    self.assertEqual(generation_pins(previous), baseline_pins)
                    self.assertEqual((first["version"], first["commit"], first["state"]),
                                     (version, candidate_commit, "active"))
                    self.assertEqual(generation_pins(first), baseline_pins)
                    # On a completed installation the periodic reconciler may
                    # adopt a changed image HLS adapter as a second generation.
                    # Prove the precise chain and bytes, never accept arbitrary drift.
                    image_hls = docker([
                        "exec", pending_container, "sha256sum", "/adapters/integrated-recorder-adapter-hls",
                    ]).stdout.split()[0]
                    deadline = time.monotonic() + 30
                    while image_hls != previous_hls and activated["registry"]["active_generation_id"] == first_id:
                        if time.monotonic() >= deadline:
                            self.fail("changed bundled HLS was not reconciled after migration")
                        time.sleep(0.2)
                        activated = assert_running_identity(self, pending_container, tag, candidate_commit)
                    active_pins = generation_pins(activated["generation"])
                    self.assertEqual(active_pins[1:], baseline_pins[1:])
                    current_hls = bundled_hls_digest(self, pending_container, active_pins[0])
                    if current_hls != previous_hls:
                        self.assertNotEqual(active_pins[0], baseline_pins[0])
                        self.assertNotEqual(activated["registry"]["active_generation_id"], first_id)
                        predecessor_id = first_id
                    else:
                        self.assertEqual(active_pins, baseline_pins)
                        self.assertEqual(activated["registry"]["active_generation_id"], first_id)
                        predecessor_id = baseline_generation_id
                    self.assertEqual(activated["registry"]["previous_generation_id"], predecessor_id)
                    predecessor = first_activation["generations"][predecessor_id]
                    print(f"RC12={baseline_generation_id} migration={first_id} "
                          f"ready={activated['registry']['active_generation_id']} "
                          f"verified_hls_transition={previous_hls != current_hls}", flush=True)
                    check_network(pending_container, pending)
                    config_path.unlink()
                    args_candidate.identity_network_config = None
                    args_candidate.peer_turn_urls = None
                    args_candidate.peer_turn_secret_file = None
                    activated_id = activated["registry"]["active_generation_id"]
                    self.assertNotEqual(activated_id, baseline_generation_id)
                    self.assertEqual(installed_accounts(int(baseline_metadata["port"]), owner_cookie, viewer_cookie), accounts)
                    assert_signed_out_session(int(baseline_metadata["port"]), signed_out)
                    check_integrity_setting(
                        installed_api(int(baseline_metadata["port"]), owner_cookie, "/api/settings"), pending=False,
                    )
                    run_upgrade_archive_fixture(self, pending_container, "verify", baseline_pins[1])
                    check_upgrade_vod(self, int(baseline_metadata["port"]), viewer_cookie)

                    # An unversioned retry must resume the exact active candidate,
                    # even if a newer release is now available.
                    with mock.patch.object(args_candidate, "version", None), mock.patch.object(
                        install, "prepare_release", side_effect=AssertionError("retry re-selected the release"),
                    ), mock.patch.object(
                        install, "prepare_source", return_value=(Path.cwd().resolve(), candidate_time),
                    ):
                        install.install(args_candidate)
                    candidate_metadata = install.load_metadata(install_dir / "deployment.json")
                    self.assertIsNone(install.read_pending(install_dir / "deployment.pending.json"))
                    self.assertEqual(candidate_metadata["release"]["version"], version)
                    self.assertEqual(candidate_metadata["release"]["commit"], candidate_commit)
                    candidate_container = compose_container(install_dir)
                    assert_legacy_plugin_settings(candidate_container, plugin_settings)
                    migrated = assert_running_identity(self, candidate_container, tag, candidate_commit)
                    check_network(candidate_container, candidate_metadata)
                    self.assertEqual(migrated["registry"]["active_generation_id"], activated_id)
                    self.assertNotEqual(migrated["registry"]["active_generation_id"], baseline_generation_id)
                    self.assertEqual(migrated["registry"]["previous_generation_id"], predecessor_id)
                    retained = migrated["registry"]["generations"][predecessor_id]
                    self.assertEqual(retained["state"], "draining")
                    self.assertEqual(generation_pins(retained), generation_pins(predecessor))
                    for key in ("version", "commit"):
                        self.assertEqual(retained[key], predecessor[key])
                    self.assertEqual(generation_pins(migrated["generation"]), active_pins)
                    self.assertTrue(before_release_dirs.issubset(release_directories(candidate_container)))
                    assert_storage_pin(self, candidate_container, baseline_pins[1])
                    run_upgrade_archive_fixture(self, candidate_container, "verify", baseline_pins[1])
                    run_upgrade_recovery_fixture(self, candidate_container, "create")
                    check_upgrade_vod(self, int(candidate_metadata["port"]), viewer_cookie)
                    self.assertEqual(install.wait_for_runtime(
                        int(candidate_metadata["port"]), candidate_metadata["release"], timeout=30,
                        bind=candidate_metadata["bind"],
                    )["version"], version)
                    self.assertEqual(installed_accounts(int(candidate_metadata["port"]), owner_cookie, viewer_cookie), accounts)
                    assert_signed_out_session(int(candidate_metadata["port"]), signed_out)
                    docker([
                        "exec", "--user", f"{install.CONTAINER_UID}:{install.CONTAINER_GID}", candidate_container,
                        "/bin/sh", "-ec",
                        f"test \"$(cat /data/{state_marker})\" = state-preserved && test \"$(cat /data/recordings/{archive_marker})\" = archive-preserved",
                    ])

                    active_id = migrated["registry"]["active_generation_id"]
                    migrated_pins = tuple(
                        migrated["generation"].get(key)
                        for key in ("adapter_set_id", "storage_provider_set_id", "storage_instance_id")
                    )
                    # The Control Plane was started without a Node Key. Create it
                    # through the migrated RC12 session while witnesses are offline.
                    port = int(candidate_metadata["port"])
                    check_pinned_https(candidate_container, candidate_metadata, owner_cookie, certificate, active_id)
                    self.assertEqual(installed_api(port, owner_cookie, "/api/node-identity/status"),
                                     {"created": False, "node": None})
                    created = installed_api(port, owner_cookie, "/api/node-identity/create", "POST", {})
                    self.assertTrue(created["created"] and created["audit_recorded"])
                    node = created["node"]
                    self.check_node_key(candidate_container, port, owner_cookie, node)
                    # RC12 had no provider quota. Writes require admin rights,
                    # and a saved policy must not impersonate the running limit.
                    self.check_provider_quota(port, owner_cookie, "0", "0")
                    patch = {"replication": {"provider_capacity_bytes": "1048576"}}
                    with self.assertRaises(urllib.error.HTTPError) as denied:
                        installed_api(port, viewer_cookie, "/api/settings", "PUT", patch)
                    self.assertEqual(denied.exception.code, 403)
                    self.check_provider_quota(port, owner_cookie, "0", "0")
                    installed_api(port, owner_cookie, "/api/settings", "PUT", patch)
                    self.check_provider_quota(port, owner_cookie, "1048576", "0")
                    # Re-running the same pinned upgrade and recreating the
                    # container must not stage duplicate generations or rotate pins.
                    install_candidate()
                    install.run(install.compose_command(
                        install_dir / "compose.yaml", "up", "-d", "--no-build", "--force-recreate",
                        "--wait", "--wait-timeout", "180", "archiver",
                    ))
                    restarted = compose_container(install_dir)
                    assert_legacy_plugin_settings(restarted, plugin_settings)
                    final = assert_running_identity(self, restarted, tag, candidate_commit)
                    check_network(restarted, install.load_metadata(install_dir / "deployment.json"))
                    self.assertEqual(final["registry"]["active_generation_id"], active_id)
                    self.assertEqual(
                        tuple(final["generation"].get(key) for key in (
                            "adapter_set_id", "storage_provider_set_id", "storage_instance_id",
                        )), migrated_pins,
                    )
                    run_upgrade_archive_fixture(self, restarted, "verify", baseline_pins[1])
                    run_upgrade_recovery_fixture(self, restarted, "verify")
                    check_upgrade_vod(self, int(candidate_metadata["port"]), viewer_cookie)
                    self.assertEqual(installed_accounts(int(candidate_metadata["port"]), owner_cookie, viewer_cookie), accounts)
                    assert_signed_out_session(int(candidate_metadata["port"]), signed_out)
                    self.assertIsNone(install.read_pending(install_dir / "deployment.pending.json"))
                    check_pinned_https(restarted, candidate_metadata, owner_cookie, certificate, active_id)
                    check_viewer_relogin(port, viewer, viewer_cookie, accounts["viewer"][0])
                    self.check_node_key(restarted, port, owner_cookie, node)
                    self.check_provider_quota(port, owner_cookie, "1048576", "1048576")
                    self.assert_offline_restore(install_dir, candidate_metadata, active_id, migrated_pins,
                                                accounts, owner_cookie, viewer_cookie, node, certificate, signed_out, plugin_settings)
                    print(
                        "RC12 -> v0.2 candidate Docker acceptance PASS: "
                        f"RC12={RC12_COMMIT}; candidate={candidate_commit}; active_generation={active_id}; "
                        "Owner session, canonical archive fixture, and provider pins survived retry/recreation"
                    )
                finally:
                    for compose_path in (install_dir / "compose.yaml", install_dir / "compose.pending.yaml"):
                        if compose_path.exists():
                            install.run(install.compose_command(compose_path, "down", "--remove-orphans"), check=False)
                    volume_info = docker(["volume", "inspect", "--format={{.Name}}", volume], check=False)
                    if volume_info.returncode == 0 and volume_info.stdout.strip() == volume:
                        docker(["volume", "rm", volume])
                    if archive.exists():
                        cleanup = docker([
                            "run", "--rm", "--user", "0:0", "--entrypoint", "/bin/sh",
                            "--volume", f"{root}:/acceptance", "alpine:3.21", "-ec",
                            f"chown -R {os.getuid()}:{os.getgid()} '/acceptance/{archive.name}' && chmod -R u+rwX '/acceptance/{archive.name}'",
                        ], check=False)
                        if cleanup.returncode != 0:
                            raise AssertionError("could not restore ownership of the isolated RC12 archive")


class DiagnosticImageLinuxDockerTests(unittest.TestCase):
    """Run normal and deliberately failing provider startup in a Docker image."""

    @unittest.skipUnless(
        os.environ.get("IR_RUN_STORAGE_DIAGNOSTIC_DOCKER_E2E") == "1",
        "requires a fresh Linux Docker runner; set IR_RUN_STORAGE_DIAGNOSTIC_DOCKER_E2E=1",
    )
    def test_diagnostic_image_normal_provider_and_safe_failure_codes(self):
        if shutil.which("docker") is None:
            self.fail("Docker acceptance was requested but Docker is unavailable")
        commit = subprocess.run(["git", "rev-parse", "HEAD"], check=True, text=True, stdout=subprocess.PIPE).stdout.strip()
        created = subprocess.run(["git", "show", "-s", "--format=%cI", commit], check=True, text=True, stdout=subprocess.PIPE).stdout.strip()
        timestamp = dt.datetime.fromisoformat(created.replace("Z", "+00:00"))
        if not commit or len(commit) != 40 or timestamp.tzinfo is None:
            self.fail("diagnostic build identity is incomplete")
        diagnostic_version = "0.1.0-rc.10-diagnostic." + commit[:12]
        image = f"localhost/integrated-recorder-storage-diagnostic:{commit[:12]}"
        release_identity = {
            "tag": "diagnostic-" + commit[:12],
            "version": diagnostic_version,
            "commit": commit,
            "build_time": created,
            "channel": "prerelease",
            "source": install.REPOSITORY_SOURCE,
        }
        docker([
            "build", "--file", "Dockerfile", "--tag", image,
            "--label", f"org.opencontainers.image.source={install.REPOSITORY_SOURCE}",
            "--label", f"org.opencontainers.image.version={diagnostic_version}",
            "--label", f"org.opencontainers.image.revision={commit}",
            "--label", f"org.opencontainers.image.created={created}",
            "--label", "com.integrated-recorder.release-channel=prerelease",
            "--label", f"com.integrated-recorder.release-tag=diagnostic-{commit[:12]}",
            "--build-arg", f"VERSION={diagnostic_version}",
            "--build-arg", f"COMMIT={commit}",
            "--build-arg", f"BUILD_TIME={created}",
            "--build-arg", "RELEASE_CHANNEL=prerelease", ".",
        ])
        install.verify_image_labels(image, release_identity)
        install.verify_image_binaries(image, release_identity)
        image_digest = docker(["image", "inspect", "--format={{index .RepoDigests 0}}", image], check=False).stdout.strip()
        print(f"Diagnostic image identity: version={diagnostic_version} commit={commit} digest={image_digest or 'local image ID only'}")

        with tempfile.TemporaryDirectory(prefix="ir storage diagnostic ", ignore_cleanup_errors=True) as temp:
            root = Path(temp)
            normal_data, normal_archive = root / "normal-data", root / "normal-archive"
            normal_data.mkdir()
            normal_archive.mkdir()
            docker(["run", "--rm", "--user", "0:0", "--entrypoint", "/bin/sh", "--volume", f"{normal_data}:/data", "--volume", f"{normal_archive}:/data/recordings", image, "-ec", "chown -R 10001:10001 /data"])
            normal = docker([
                "run", "-d", "--name", "ir-storage-diagnostic-normal-" + uuid.uuid4().hex[:8],
                "--volume", f"{normal_data}:/data", "--volume", f"{normal_archive}:/data/recordings", image,
            ]).stdout.strip()
            try:
                health_deadline = time.monotonic() + 240
                while time.monotonic() < health_deadline:
                    state = docker(["inspect", "--format={{.State.Status}}", normal], check=False).stdout.strip()
                    if state != "running":
                        self.fail("diagnostic Runtime Host container stopped before readiness")
                    response = docker([
                        "exec", normal, "/bin/sh", "-ec", "wget -q -O- http://127.0.0.1:8080/healthz",
                    ], check=False)
                    if response.returncode == 0:
                        try:
                            health = json.loads(response.stdout)
                        except json.JSONDecodeError:
                            health = None
                        if isinstance(health, dict) and health.get("status") == "ok":
                            break
                    time.sleep(2)
                else:
                    self.fail("diagnostic Runtime Host did not pass /healthz readiness")
                if not isinstance(health, dict) or health.get("status") != "ok":
                    self.fail("diagnostic Runtime Host returned an invalid health response")
                _, generation = active_generation(normal)
                self.assertEqual(generation["version"], diagnostic_version)
                self.assertEqual(generation["commit"], commit)
                self.assertTrue(generation.get("storage_provider_set_id"))
                catalog = json.loads(docker(["exec", normal, "cat", "/data/runtime/storage-providers/state.json"]).stdout)
                self.assertTrue(catalog.get("installed"))
                print("Diagnostic normal startup: /healthz ok; bundled import, staged probe, catalog publication, provider startup and physical probe completed")
            finally:
                docker(["rm", "--force", normal], check=False)

            # Non-executable source: expect a stage/code, not raw path/error.
            nonexec = root / "non-executable-storage.local"
            nonexec.write_bytes(b"not an executable provider")
            os.chmod(nonexec, 0o644)
            nonexec_data, nonexec_archive = root / "nonexec-data", root / "nonexec-archive"
            nonexec_data.mkdir()
            nonexec_archive.mkdir()
            docker(["run", "--rm", "--user", "0:0", "--entrypoint", "/bin/sh", "--volume", f"{nonexec_data}:/data", "--volume", f"{nonexec_archive}:/data/recordings", image,
                    "-ec", "chown -R 10001:10001 /data"])
            result = docker([
                "run", "--rm", "--volume", f"{nonexec_data}:/data", "--volume", f"{nonexec_archive}:/data/recordings",
                "--volume", f"{nonexec}:/diagnostic/storage.local:ro", "--env", "IR_STORAGE_LOCAL_PLUGIN=/diagnostic/storage.local", image,
            ], check=False)
            combined = (result.stdout or "") + (result.stderr or "")
            self.assertNotEqual(result.returncode, 0, "non-executable provider unexpectedly passed validation")
            if "stage=bundled_executable_probe code=executable_invalid" not in combined:
                self.fail("non-executable failure did not report the expected safe stage/code; captured output withheld")
            if str(nonexec) in combined:
                self.fail("non-executable diagnostic exposed its source path")
            print("Diagnostic non-executable failure: stage=bundled_executable_probe code=executable_invalid; source path withheld")

            # Child stderr can contain arbitrary sensitive bytes. Only a fixed
            # category is allowed into Runtime Host startup diagnostics.
            child = root / "failing-storage.local"
            child.write_text("#!/bin/sh\nprintf '%s\\n' 'operation not permitted /private/path PRIVATE_SENTINEL' >&2\nexit 1\n", encoding="utf-8")
            os.chmod(child, 0o755)
            child_data, child_archive = root / "child-data", root / "child-archive"
            child_data.mkdir()
            child_archive.mkdir()
            docker(["run", "--rm", "--user", "0:0", "--entrypoint", "/bin/sh", "--volume", f"{child_data}:/data", "--volume", f"{child_archive}:/data/recordings", image,
                    "-ec", "chown -R 10001:10001 /data"])
            result = docker([
                "run", "--rm", "--volume", f"{child_data}:/data", "--volume", f"{child_archive}:/data/recordings",
                "--volume", f"{child}:/diagnostic/storage.local:ro", "--env", "IR_STORAGE_LOCAL_PLUGIN=/diagnostic/storage.local", image,
            ], check=False)
            combined = (result.stdout or "") + (result.stderr or "")
            self.assertNotEqual(result.returncode, 0, "failing provider unexpectedly passed validation")
            if "PRIVATE_SENTINEL" in combined or "/private/path" in combined:
                self.fail("Runtime Host leaked bounded child stderr or a child-supplied path")
            if "stage=bundled_executable_probe code=child_exit_permission_denied" not in combined:
                self.fail("child exit did not report the expected safe stage/code; captured output withheld")
            print("Diagnostic child failure: stage=bundled_executable_probe code=child_exit_permission_denied; stderr redacted")

            # Physical permission failure is distinct from import: preserve an
            # already valid bundled artifact, then make only its private marker
            # non-writable for UID 10001 inside the isolated archive.
            physical_data, physical_archive = root / "physical-data", root / "physical-archive"
            physical_data.mkdir()
            physical_archive.mkdir()
            docker([
                "run", "--rm", "--user", "0:0", "--entrypoint", "/bin/sh", "--volume", f"{physical_data}:/data", "--volume", f"{physical_archive}:/data/recordings", image,
                "-ec", "marker=$(printf '\\037').ir-storage-local; mkdir -p \"/data/recordings/$marker/other\"; chown -R 10001:10001 /data; chown -R 0:0 \"/data/recordings/$marker\"; chmod 0555 \"/data/recordings/$marker\" \"/data/recordings/$marker/other\"",
            ])
            physical = docker([
                "run", "--rm", "--volume", f"{physical_data}:/data", "--volume", f"{physical_archive}:/data/recordings", image,
            ], check=False)
            combined = (physical.stdout or "") + (physical.stderr or "")
            self.assertNotEqual(physical.returncode, 0, "non-writable physical marker unexpectedly passed the probe")
            if "stage=physical_storage_probe code=write" not in combined:
                self.fail("physical write failure did not report the expected safe stage/code; captured output withheld")
            if str(physical_archive) in combined:
                self.fail("physical probe diagnostic exposed the archive path")
            print("Diagnostic physical probe failure: stage=physical_storage_probe code=write; archive path withheld")

            # Restore the host user's ownership and write permissions only
            # within this one temporary root; the image correctly owns its
            # dedicated bind mounts as UID 10001 while the tests run.
            docker([
                "run", "--rm", "--user", "0:0", "--entrypoint", "/bin/sh",
                "--volume", f"{root}:/acceptance", image, "-ec",
                f"chown -R {os.getuid()}:{os.getgid()} /acceptance && chmod -R u+rwX /acceptance",
            ])


if __name__ == "__main__":
    unittest.main(verbosity=2)
