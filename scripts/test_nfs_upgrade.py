"""Disposable GitHub Linux NFSv3 named-volume installer upgrade acceptance."""

import base64
import http.cookies
import json
import subprocess
import urllib.request
import os
from pathlib import Path
import ssl
import tempfile
import unittest
import uuid
from unittest import mock

import install
import test_storage_provider_linux_acceptance as fixtures
from ci_signed_nfs import SHA023, SHA024, SHA025, SHA026, SHA027, upgrade_pair
from ci_live_nfs import installed_adapter_digest, no_gaps, verify_plugin_pins


BASELINE = "fe54ae6d25c1c1b117930a0cc86965cb75a8d3ee"


class SignedUpgradePair(unittest.TestCase):
    def test_installed_adapter_digest_checks_manifest_and_bytes(self):
        digest, commit = "a" * 64, "b" * 40
        manifest = {"release_version": "0.2.8", "commit": commit, "channel": "stable",
                    "artifacts": [{"role": "adapter-runtime", "filename": "adapter-runtime-linux-amd64",
                                   "sha256": digest, "size": 123}]}
        with mock.patch("ci_live_nfs.stored", return_value=manifest), \
             mock.patch("ci_live_nfs.fixtures.docker") as docker:
            docker.side_effect = [mock.Mock(stdout=digest + "  file\n"), mock.Mock(stdout="123\n")]
            self.assertEqual(installed_adapter_digest("container", "0.2.8", commit), digest)
            docker.side_effect = [mock.Mock(stdout="c" * 64 + "  file\n"), mock.Mock(stdout="123\n")]
            with self.assertRaises(AssertionError):
                installed_adapter_digest("container", "0.2.8", commit)
            with self.assertRaises(AssertionError):
                installed_adapter_digest("container", "0.2.7", commit)

    def test_web_update_plugin_pins(self):
        before = ("generation-a", "old-hls", "local-digest", "local-set", "local-instance")
        unchanged = ("generation-b", *before[1:])
        promoted = ("generation-b", "signed", "signed", "new-set", before[4])
        external = ("generation-b", "signed", *before[2:])
        verify_plugin_pins(before, unchanged, "local", None)
        verify_plugin_pins(before, promoted, "local", "signed")
        verify_plugin_pins(before, external, "nfs", "signed")
        for after, provider, digest in (
            (promoted, "local", None),
            (unchanged, "local", "signed"),
            (promoted, "local", "different"),
            (external, "local", "signed"),
            (promoted, "nfs", "signed"),
            ((*promoted[:3], before[3], promoted[4]), "local", "signed"),
            ((*promoted[:4], "different-instance"), "local", "signed"),
        ):
            with self.subTest(after=after, provider=provider):
                with self.assertRaises(AssertionError):
                    verify_plugin_pins(before, after, provider, digest)

    def test_missing_gap_history_is_not_a_clean_handover(self):
        clean = {"format_version": 2, "gap_history_status": "available",
                 "statistics": {"gap_count": 0, "gap_segment_count": 0}}
        self.assertTrue(no_gaps(clean))
        for patch in ({"gap_history_status": "unavailable"}, {"gap_history_status": None},
                      {"gap_history_truncated": True}, {"gaps": [{}]}, {"gap_history": [{}]},
                      {"sharded_archive": {"gap_count": 1}},
                      {"statistics": {"gap_count": 1, "gap_segment_count": 1}}):
            with self.subTest(patch=patch):
                self.assertFalse(no_gaps({**clean, **patch}))

    def test_release_and_rehearsal_pairs(self):
        candidate = "a" * 40
        self.assertEqual(upgrade_pair("refs/tags/v0.2.8", candidate),
                         ("0.2.7", SHA027, "0.2.8", candidate))
        self.assertEqual(upgrade_pair("refs/tags/v0.2.7", candidate),
                         ("0.2.6", SHA026, "0.2.7", candidate))
        self.assertEqual(upgrade_pair("refs/tags/v0.2.6", candidate),
                         ("0.2.5", SHA025, "0.2.6", candidate))
        self.assertEqual(upgrade_pair("refs/tags/v0.2.5", candidate),
                         ("0.2.4", SHA024, "0.2.5", candidate))
        self.assertEqual(upgrade_pair("refs/tags/v0.2.4", candidate),
                         ("0.2.3", SHA023, "0.2.4", candidate))
        self.assertEqual(upgrade_pair("refs/heads/feat/v0.2-m0-foundation", candidate),
                         ("0.2.4", SHA024, "0.2.5", SHA025))
        with self.assertRaises(SystemExit):
            upgrade_pair("refs/heads/feat/v0.2-nfs-adoption", candidate)
        with self.assertRaises(SystemExit):
            upgrade_pair("refs/tags/v0.2.4-rc.1", candidate)
        with self.assertRaises(SystemExit):
            upgrade_pair("refs/tags/v0.2.3", candidate)


@unittest.skipUnless(os.environ.get("IR_NFS_UPGRADE_VOLUME"), "requires the isolated NFS CI fixture")
class NFSUpgrade(unittest.TestCase):
    def test_upgrade(self):
        # This test accepts only the volume created by ci_archive_nfs.sh.
        self.assertEqual(os.environ.get("GITHUB_ACTIONS"), "true")
        self.assertEqual(os.environ.get("IR_RUNNER_KIND"), "github-hosted")
        self.assertEqual(os.environ.get("RUNNER_OS"), "Linux")
        self.assertEqual(os.environ.get("GITHUB_REPOSITORY"), "integrated-recorder/core")
        self.assertEqual(os.environ.get("GITHUB_REF"), "refs/heads/feat/v0.2-m0-foundation")
        volume = os.environ["IR_NFS_UPGRADE_VOLUME"]
        self.assertRegex(volume, r"^ir-archive-nfs\.[A-Za-z0-9]+-v3$")
        candidate = os.environ["GITHUB_SHA"]
        self.assertRegex(candidate, r"^[0-9a-f]{40}$")
        self.assertNotEqual(candidate, BASELINE)
        df = list(map(int, os.environ["IR_NFS_UPGRADE_DF"].split()))
        self.assertEqual(len(df), 3)
        inspection = json.loads(fixtures.docker(["volume", "inspect", volume]).stdout)[0]
        self.assertEqual(inspection["Driver"], "local")
        self.assertEqual(inspection["Options"]["type"], "nfs")
        self.assertIn("vers=3", inspection["Options"]["o"].split(","))
        self.assertTrue(inspection["Options"]["device"].startswith(":/tmp/ir-archive-nfs."))

        project = "ir-nfs-upgrade-" + uuid.uuid4().hex[:12]
        state_volume = project + "-state"
        with tempfile.TemporaryDirectory(prefix="ir-nfs-upgrade-", ignore_cleanup_errors=True) as tmp:
            root = Path(tmp)
            app, archive = root / "app", root / "original-archive"
            network = {
                "discovery": ["https://d1.invalid", "https://d2.invalid"],
                "threshold": 2,
                "witnesses": [
                    {"url": f"https://w{i}.invalid",
                     "public_key": base64.urlsafe_b64encode(os.urandom(32)).decode().rstrip("=")}
                    for i in range(3)
                ],
            }
            pins_file, secret = root / "pins.json", root / "turn-secret"
            pins_file.write_text(json.dumps(network), encoding="utf-8")
            secret.write_text(os.urandom(32).hex(), encoding="utf-8")
            secret.chmod(0o400)
            # A trailer opts this disposable runner into packaging a second,
            # previously CI-verified application commit. Never use release keys.
            selected = subprocess.check_output([
                "git", "log", "-1", "--format=%(trailers:key=Test-Signed-App,valueonly)"
            ], text=True).strip()
            trailer = subprocess.check_output([
                "git", "log", "-1", "--format=%(trailers:key=Test-Stable-Web,valueonly)"
            ], text=True).strip()
            self.assertIn(trailer, ("", "0.2.0"))
            self.assertFalse(trailer and selected)
            extra = []
            if selected:
                from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
                from cryptography.hazmat.primitives.serialization import Encoding, PrivateFormat, PublicFormat, NoEncryption
                self.assertRegex(selected, r"^[0-9a-f]{40}$")
                self.assertNotEqual(selected, candidate)
                inbox, key_file, trust = root / "inbox", root / "private.b64", root / "trust.json"
                inbox.mkdir(mode=0o755)
                key = Ed25519PrivateKey.generate()
                pub = key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
                seed = key.private_bytes(Encoding.Raw, PrivateFormat.Raw, NoEncryption())
                key_file.touch(mode=0o600)
                key_file.write_bytes(base64.b64encode(seed + pub))
                trust.write_text(json.dumps([{"key_id": "dev-ci", "public_key_base64": base64.b64encode(pub).decode()}]))
                extra = ["--dev-update-dir", str(inbox), "--dev-trust-file", str(trust)]
            baseline_args = install.cli_parser().parse_args([
                "--install-dir", str(app), "--recordings-dir", str(archive), "--dev-commit", BASELINE,
            ])
            upgrade_args = install.cli_parser().parse_args([
                "--install-dir", str(app), "--upgrade", "--dev-commit", candidate,
                *extra, "--identity-network-config", str(pins_file),
                "--peer-turn-urls", "turn:relay.invalid:3478?transport=udp",
                "--peer-turn-secret-file", str(secret),
            ])
            with mock.patch.object(install, "COMPOSE_PROJECT", project), mock.patch.object(
                install, "STATE_VOLUME", state_volume
            ):
                try:
                    install.install(baseline_args)
                    meta = install.load_metadata(app / "deployment.json")
                    self.assertEqual(meta["release"]["commit"], BASELINE)
                    container = fixtures.compose_container(app)
                    tag = "v0.2.0-dev.g" + BASELINE
                    baseline = fixtures.assert_running_identity(self, container, tag, BASELINE)
                    pins = fixtures.generation_pins(baseline["generation"])
                    self.assertTrue(all(pins))
                    # Simulate an existing deployment whose operator replaced the
                    # archive bind with a Docker named NFS volume. Preserve the
                    # original deployment metadata before creating any fixtures.
                    install.run(install.compose_command(app / "compose.yaml", "stop", "archiver"))
                    compose = app / "compose.yaml"
                    text = compose.read_text()
                    bind = ("      - type: bind\n"
                            f"        source: {install.quote_yaml(str(archive))}\n"
                            "        target: /data/recordings\n"
                            "        bind:\n          create_host_path: false\n")
                    self.assertEqual(text.count(bind), 1)
                    text = text.replace(bind, "      - type: volume\n        source: archive-fixture\n"
                                        "        target: /data/recordings\n        volume:\n          nocopy: true\n")
                    text += f"  archive-fixture:\n    external: true\n    name: {volume}\n"
                    compose.write_text(text)
                    install.run(install.compose_command(compose, "up", "-d", "--no-build", "--wait",
                                                        "--wait-timeout", "180", "archiver"))
                    container = fixtures.compose_container(app)
                    image = fixtures.docker(["inspect", "--format", "{{.Image}}", container]).stdout.strip()
                    fixtures.docker(["run", "--rm", "--network", "none", "--user", "0:0",
                                     "--entrypoint", "/bin/chown", "--mount",
                                     f"type=bind,src={secret},dst=/fixture", image, "10001:10001", "/fixture"])
                    port = int(meta["port"])
                    owner = fixtures.bootstrap_and_capture_session(port)
                    viewer = {"login": "nfs-viewer", "password": uuid.uuid4().hex}
                    viewer_cookie, accounts = fixtures.prepare_installed_accounts(port, owner, viewer)
                    signed_out = fixtures.sign_out_upgrade_viewer(port, viewer)
                    fixtures.installed_api(port, owner, "/api/runtime/https", "PUT",
                                           {"hosts": ["127.0.0.1"], "redirect_http": False})
                    cert = ssl.get_server_certificate(("127.0.0.1", int(meta["https_port"])), timeout=10)
                    fixtures.run_upgrade_archive_fixture(self, container, "create", pins[1])
                    fixtures.check_upgrade_vod(self, port, viewer_cookie)
                    fixtures.docker(["exec", "--user", "10001:10001", container, "sh", "-ec",
                                     "printf state-preserved >/data/rc12-v020-state-marker; "
                                     "printf archive-preserved >/data/recordings/rc12-v020-archive-marker"])

                    def verify_mount_and_state(current):
                        mounts = json.loads(fixtures.docker(["inspect", "--format", "{{json .Mounts}}", current]).stdout)
                        by_target = {m["Destination"]: m for m in mounts}
                        self.assertEqual(by_target["/data/recordings"]["Type"], "volume")
                        self.assertEqual(by_target["/data/recordings"]["Name"], volume)
                        self.assertEqual(by_target["/data"]["Name"], state_volume)
                        fixtures.docker(["exec", "--user", "10001:10001", current, "sh", "-ec",
                                         'test "$(id -u):$(id -g)" = 10001:10001; '
                                         'test "$(cat /data/rc12-v020-state-marker)" = state-preserved; '
                                         'test "$(cat /data/recordings/rc12-v020-archive-marker)" = archive-preserved; '
                                         'grep " /data/recordings " /proc/self/mountinfo | grep " - nfs " | grep "vers=3"'])
                        self.assertEqual(fixtures.installed_accounts(port, owner, viewer_cookie), accounts)
                        fixtures.assert_signed_out_session(port, signed_out)

                    verify_mount_and_state(container)
                    # Fail only final verification after Compose has started the
                    # new image, then resume the durable pending deployment.
                    with mock.patch.object(install, "wait_for_runtime",
                                           side_effect=install.InstallError("NFS upgrade verification fault")):
                        with self.assertRaisesRegex(install.InstallError, "NFS upgrade verification fault"):
                            install.install(upgrade_args)
                    pending = install.read_pending(app / "deployment.pending.json")
                    self.assertTrue(pending["compose_started"])
                    self.assertEqual(pending["release"]["commit"], candidate)
                    self.assertEqual(install.load_metadata(app / "deployment.json")["release"]["commit"], BASELINE)
                    # Resume the exact pending image without selecting a release.
                    install.install(upgrade_args)
                    updated = install.load_metadata(app / "deployment.json")
                    self.assertEqual(updated["release"]["commit"], candidate)
                    self.assertEqual(updated["recordings_volume"], volume)
                    self.assertIsNone(install.read_pending(app / "deployment.pending.json"))
                    current = fixtures.compose_container(app)
                    tag = "v0.2.0-dev.g" + candidate
                    result = fixtures.assert_running_identity(self, current, tag, candidate)
                    self.assertEqual(fixtures.generation_pins(result["generation"])[1:], pins[1:])

                    def verify_candidate(current):
                        verify_mount_and_state(current)
                        fixtures.assert_storage_pin(self, current, pins[1])
                        fixtures.run_upgrade_archive_fixture(self, current, "verify", pins[1])
                        fixtures.check_upgrade_vod(self, port, viewer_cookie)
                        fs = fixtures.installed_api(port, owner, "/api/system/storage")
                        dashboard = fixtures.installed_api(port, owner, "/api/dashboard")
                        for record, available in ((fs, "filesystem_available_bytes"), (dashboard, "filesystem_free_bytes")):
                            self.assertTrue(record["capacity_known"])
                            self.assertEqual(record["filesystem_total_bytes"], df[0])
                            self.assertLessEqual(abs(record["filesystem_used_bytes"] - df[1]), 4 << 20)
                            self.assertLessEqual(abs(record[available] - df[2]), 4 << 20)
                        self.assertEqual(updated["identity_network"], network)
                        self.assertEqual(updated["peer_ice"]["turn_secret_file"], str(secret.resolve()))
                        mounts = json.loads(fixtures.docker(["inspect", "--format", "{{json .Mounts}}", current]).stdout)
                        turn = [m for m in mounts if m["Destination"] == install.CONTAINER_TURN_SECRET_FILE]
                        self.assertEqual(len(turn), 1)
                        self.assertFalse(turn[0]["RW"])
                        fixtures.docker(["exec", current, "/opt/integrated-recorder/initial/control-plane", "--check-peer-turn"])
                        for key, expected in (
                            ("IR_DISCOVERY_PROVIDERS", ",".join(network["discovery"])),
                            ("IR_IDENTITY_WITNESS_CONFIG", {k: network[k] for k in ("threshold", "witnesses")}),
                        ):
                            value = fixtures.docker(["exec", current, "printenv", key]).stdout.strip()
                            self.assertEqual(json.loads(value) if isinstance(expected, dict) else value, expected)
                        active_id = fixtures.active_generation(current)[0]["active_generation_id"]
                        fixtures.check_pinned_https(current, updated, owner, cert, active_id)

                    verify_candidate(current)
                    fixtures.run_upgrade_recovery_fixture(self, current, "create")
                    install.run(install.compose_command(app / "compose.yaml", "up", "-d", "--no-build",
                                                        "--force-recreate", "--wait", "--wait-timeout", "180", "archiver"))
                    restarted = fixtures.compose_container(app)
                    verify_candidate(restarted)
                    fixtures.run_upgrade_recovery_fixture(self, restarted, "verify")
                    print("NFSv3 named-volume installer upgrade and restart PASS", flush=True)
                    if selected:
                        subprocess.run(["git", "fetch", "--no-tags", "--depth=1", install.REPOSITORY_URL, selected], check=True)
                        subprocess.run(["scripts/pack-dev-update.sh", "--sha", selected, "--key-id", "dev-ci",
                                        "--key-file", str(key_file), "--inbox", str(inbox)], check=True)
                        key_file.unlink()
                        origin = f"http://127.0.0.1:{port}"
                        path = "/api/runtime/update"
                        before = fixtures.generation_pins(fixtures.active_generation(restarted)[1])
                        for op in ("check", "stage", "activate"):
                            req = urllib.request.Request(origin + path + "/" + op, data=b"{}", headers={
                                "Cookie": owner, "Origin": origin, "Content-Type": "application/json",
                                "X-CSRF-Token": http.cookies.SimpleCookie(owner)["ir_csrf"].value,
                                "X-IR-Development-Commit": selected,
                            })
                            with urllib.request.urlopen(req, timeout=90) as response:
                                status = json.load(response)
                            self.assertTrue(status["development_updates"])
                            self.assertEqual(status["verification_state"], "verified")
                            role = {"check": "available_release", "stage": "staged_release", "activate": "application"}[op]
                            self.assertEqual(status[role]["commit"], selected)
                        activated = status["default_engine"]["id"]
                        for attempt in range(2):
                            if attempt:
                                fixtures.docker(["restart", restarted])
                                install.run(install.compose_command(app / "compose.yaml", "up", "-d", "--no-recreate",
                                                                   "--wait", "--wait-timeout", "180", "archiver"))
                            status = fixtures.installed_api(port, owner, path)
                            self.assertEqual(status["host"]["commit"], candidate)
                            self.assertEqual(status["default_engine"]["id"], activated)
                            self.assertEqual(status["active_control"]["id"], activated)
                            for role in ("application", "active_control", "default_engine"):
                                self.assertEqual(status[role]["commit"], selected)
                            self.assertEqual(fixtures.generation_pins(fixtures.active_generation(restarted)[1]), before)
                            verify_mount_and_state(restarted)
                            fixtures.check_upgrade_vod(self, port, viewer_cookie)
                        print("NFSv3 signed application pin, activation and restart PASS", flush=True)
                    if trailer:
                        stable = "46f5f4b092755bfd9bcc08e7f8b45bb40376c866"
                        before = fixtures.generation_pins(fixtures.active_generation(restarted)[1])
                        catalog = fixtures.assert_storage_pin(self, restarted, before[1])
                        desired = catalog["storage_instances"][before[2]]["desired_set_id"]
                        self.assertNotEqual(desired, before[1], "must exercise an inherited storage pin")
                        print("Before stable update: desired provider differs from the active pin", flush=True)
                        # Rehearse the operator's 15-minute maintenance configuration.
                        compose = app / "compose.yaml"
                        text = compose.read_text()
                        self.assertEqual(text.count("    environment:\n"), 1)
                        compose.write_text(text.replace("    environment:\n",
                            '    environment:\n      IR_ENGINE_READY_TIMEOUT_SECONDS: "900"\n'))
                        for _ in range(2):
                            subprocess.run(["python3", "scripts/prepare-stable-web.py", "--install-dir", str(app)],
                                           check=True)
                        install.run(install.compose_command(app / "compose.yaml", "up", "-d", "--no-build",
                                                            "--pull", "never", "--wait", "--wait-timeout", "180",
                                                            "archiver"))
                        restarted = fixtures.compose_container(app)
                        verify_mount_and_state(restarted)
                        env = dict(os.environ, IR_TEST_OWNER_COOKIE=owner,
                                   IR_TEST_ORIGIN=f"http://127.0.0.1:{port}", IR_TEST_STABLE_COMMIT=stable)
                        subprocess.run(["node", "scripts/test-stable-web-update.mjs"], check=True, env=env)
                        activated = fixtures.active_generation(restarted)[0]["active_generation_id"]
                        for attempt in range(2):
                            if attempt:
                                fixtures.docker(["restart", restarted])
                                install.run(install.compose_command(app / "compose.yaml", "up", "-d", "--no-recreate",
                                                                   "--wait", "--wait-timeout", "180", "archiver"))
                            status = fixtures.installed_api(port, owner, "/api/runtime/update")
                            self.assertEqual(status["host"]["commit"], candidate)
                            for role in ("active_control", "default_engine"):
                                self.assertEqual(status[role]["id"], activated)
                            for role in ("application", "active_control", "default_engine"):
                                self.assertEqual(status[role]["commit"], stable)
                            self.assertEqual(status["application"]["version"], "0.2.0")
                            self.assertEqual(fixtures.generation_pins(fixtures.active_generation(restarted)[1])[1:],
                                             before[1:])
                            verify_mount_and_state(restarted)
                            fixtures.assert_storage_pin(self, restarted, before[1])
                            fixtures.run_upgrade_archive_fixture(self, restarted, "verify", before[1])
                            fixtures.check_upgrade_vod(self, port, viewer_cookie)
                        print("NFSv3 stable web update and restart PASS", flush=True)
                        # The tag is not published during development. Substitute only
                        # publication discovery with this runner's verified checkout.
                        # All image, prior signature, mount and activation checks run.
                        print("Testing local 0.2.6 image fixture (not a published release)", flush=True)
                        src, stamp = install.development_source(app, candidate)
                        selection = ({"tag_name": "v0.2.6"}, candidate, stamp,
                                     {"channel": "stable", "manifest_identity_checked": False})
                        # Move only this disposable runner's development Docker tag.
                        image_tag = fixtures.docker(["inspect", "-f", "{{.Config.Image}}", restarted]).stdout.strip()
                        self.assertIn(candidate[:8], image_tag)
                        fixtures.docker(["pull", "alpine:3.21"])
                        fixtures.docker(["image", "tag", "alpine:3.21", image_tag])
                        with self.assertRaisesRegex(install.InstallError, "tag has moved"):
                            install.live_rollback_image(app, json.loads((app / "deployment.json").read_text()))
                        patch_args = install.cli_parser().parse_args([
                            "--install-dir", str(app), "--upgrade", "--version", "v0.2.6",
                            "--expected-running-image-id",
                            fixtures.docker(["inspect", "-f", "{{.Image}}", restarted]).stdout.strip(),
                        ])
                        with mock.patch.object(install, "prepare_release", return_value=selection), \
                                mock.patch.object(install, "prepare_source", return_value=(src, stamp)):
                            install.install(patch_args)
                        patched = fixtures.compose_container(app)
                        patched_state, patched_active = fixtures.active_generation(patched)
                        patched_pins = fixtures.generation_pins(patched_active)
                        self.assertEqual(patched_pins[2], before[2])
                        self.assertNotEqual(patched_pins[1], before[1])
                        for attempt in range(2):
                            if attempt:
                                fixtures.docker(["restart", patched])
                                install.run(install.compose_command(app / "compose.yaml", "up", "-d", "--no-recreate",
                                                                    "--wait", "--wait-timeout", "180", "archiver"))
                            verify_mount_and_state(patched)
                            status = fixtures.installed_api(port, owner, "/api/runtime/update")
                            for role in ("host", "application", "active_control", "default_engine"):
                                self.assertEqual(status[role]["commit"], candidate)
                                self.assertEqual(status[role]["version"], "0.2.6")
                            current_state, active = fixtures.active_generation(patched)
                            self.assertEqual(current_state["active_generation_id"], patched_state["active_generation_id"])
                            self.assertEqual(fixtures.generation_pins(active)[1:], patched_pins[1:])
                            fixtures.assert_storage_pin(self, patched, patched_pins[1])
                            fixtures.check_upgrade_vod(self, port, viewer_cookie)
                        print("NFSv3 signed 0.2.0 application to local patch image fixture PASS", flush=True)
                    fixtures.check_viewer_relogin(port, viewer, viewer_cookie, accounts["viewer"][0])
                finally:
                    for path in (app / "compose.yaml", app / "compose.pending.yaml"):
                        if path.exists():
                            fixtures.docker(["compose", "--project-name", project, "--file", str(path), "down"], check=False)
                    fixtures.docker(["volume", "rm", state_volume], check=False)
                    # Only the disposable pre-NFS bind is owned by container UID 10001.
                    if archive.exists():
                        fixtures.docker(["run", "--rm", "--network", "none", "--user", "0:0",
                                         "--mount", f"type=bind,src={archive},dst=/original",
                                         "alpine:3.21", "chown", "-R", f"{os.getuid()}:{os.getgid()}", "/original"])


if __name__ == "__main__":
    unittest.main()
