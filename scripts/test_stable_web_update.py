import hashlib
import json
import runpy
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import install
from test_install import deployment_config

bridge = runpy.run_path(str(Path(__file__).with_name('prepare-stable-web.py')))


class StableWebTest(unittest.TestCase):
    def test_only_changes_update_settings_and_adds_readonly_mount(self):
        for dev in (False, True):
            cfg = deployment_config()
            cfg.update(recordings_volume="nfs-archive", bind="100.78.57.60")
            if dev:
                cfg["dev_updates"] = {"keys": [{"key_id": "dev-local", "public_key_base64": "fixture"}],
                                      "directory": "/private-inbox"}
            old = install.render_compose(cfg)
            key = {"key_id": "official", "public_key_base64": "fixture2"}
            prepared = bridge["configure"](old, cfg, Path("/signed release"), key)
            self.assertIn('IR_DEVELOPMENT_UPDATES: "0"', prepared)
            self.assertIn('target: /run/ir-stable-0.2.0\n        read_only: true', prepared)
            self.assertIn('official', prepared)
            self.assertEqual('dev-local' in prepared, dev)
            for line in old.splitlines():
                if not line.strip().startswith(('IR_RELEASE_', 'IR_DEVELOPMENT_')):
                    self.assertIn(line, prepared.splitlines())
            with self.assertRaises(install.InstallError):
                bridge["configure"](prepared, cfg, Path("/signed release"), key)

    def test_asset_pin_and_idempotent_staging(self):
        files = {"release-trust.json": b'[{"key_id":"official"}]',
                 "release-linux-amd64.json.sig": b"fixture",
                 "release-linux-amd64.json": json.dumps({
                     "release_version": bridge["VERSION"], "commit": bridge["COMMIT"],
                     "platform": "linux", "architecture": "amd64",
                     "channel": "stable", "key_id": "official"}).encode()}
        files.update({role + "-linux-amd64": b"fixture" for role in bridge["ROLES"]})
        files["SHA256SUMS"] = "".join(hashlib.sha256(v).hexdigest() + "  " + k + "\n"
                                     for k, v in files.items()).encode()
        api = mock.Mock()
        api.read.side_effect = lambda url, *_: files[url.split("/")[-1]]
        prepare = bridge["prepare_bundle"]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with self.assertRaises(install.InstallError):
                prepare(root, "amd64", api)
            with mock.patch.dict(prepare.__globals__, SUMS_SHA256=bridge["sha"](files["SHA256SUMS"])):
                bundle, key = prepare(root, "amd64", api)
                self.assertEqual(prepare(root, "amd64", api), (bundle, key))
                f = bundle / "release.json.sig"
                f.chmod(0o600)
                f.write_bytes(b"bad")
                with self.assertRaises(install.InstallError):
                    prepare(root, "amd64", api)

    def test_web_transition_fences_old_hosts_with_inherited_pins(self):
        state = {"active_generation_id": "a", "generations": {"a": {
            "state": "active", "storage_instance_id": "local", "storage_provider_set_id": "prior"}}}
        providers = {"storage_instances": {"local": {"desired_set_id": "next"}}}
        check = bridge["check_restart_pins"]
        with self.assertRaisesRegex(install.InstallError, "inherited provider"):
            check({}, state, providers)
        check({"com.integrated-recorder.stable-web-pins": "1"}, state, providers)
        providers["storage_instances"]["local"]["desired_set_id"] = "prior"
        check({}, state, providers)
        state["staged_generation_id"] = "pending"
        with self.assertRaises(install.InstallError):
            check({}, state, providers)

    def test_installer_cannot_erase_transition_trust(self):
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "compose.before-stable-0.2.0.yaml").touch()
            with self.assertRaisesRegex(install.InstallError, "stable web transition"):
                install.install(install.cli_parser().parse_args(["--install-dir", tmp]))
