import base64
import ast
import contextlib
import io
import json
import ipaddress
import os
import shutil
import socket
import subprocess
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest import mock

import install


COMMIT = "0547bd128ec309d281100bc1f3a45f35c233b00b"
BUILD_TIME_API = "2025-04-05T06:07:08Z"
BUILD_TIME_GIT = "2025-04-05T06:07:08+00:00"
IMAGE_ID = "sha256:" + "a" * 64


def docker_identity_result(argv):
    if argv[0:3] == ["docker", "image", "inspect"] and "{{.Id}}" in argv:
        return subprocess.CompletedProcess(argv, 0, IMAGE_ID, "")
    if argv[0:2] == ["docker", "compose"] and "ps" in argv:
        return subprocess.CompletedProcess(argv, 0, "container", "")
    if argv[0:2] == ["docker", "inspect"] and "{{.Image}}" in argv:
        return subprocess.CompletedProcess(argv, 0, IMAGE_ID, "")
    return None


def identity_run(argv, **kwargs):
    return docker_identity_result(argv) or subprocess.CompletedProcess(argv, 0, "", "")


def release(tag="v1.2.3", prerelease=False, published="2025-01-01T00:00:00Z", draft=False):
    return {
        "tag_name": tag,
        "prerelease": prerelease,
        "draft": draft,
        "published_at": published,
        "assets": [],
    }


def manifest(tag="v1.2.3", commit=COMMIT, channel="stable", architecture="amd64", build_time=BUILD_TIME_API):
    return {
        "manifest_schema_version": 1,
        "release_version": tag[1:],
        "commit": commit,
        "build_time": build_time,
        "channel": channel,
        "key_id": "official-release-2026",
        "platform": "linux",
        "architecture": architecture,
        "artifacts": [
            {
                "role": role,
                "filename": f"{role}-linux-{architecture}",
                "size": 123,
                "sha256": "a" * 64,
            }
            for role in install.MANIFEST_ROLES
        ],
    }


def deployment_config(recordings_dir="/mnt/archive with spaces/recordings", version="1.2.3", channel="stable"):
    return {
        "release": {
            "tag": "v" + version,
            "source": install.REPOSITORY_SOURCE,
            "version": version,
            "commit": COMMIT,
            "build_time": BUILD_TIME_GIT,
            "channel": channel,
        },
        "source_dir": "/tmp/integrated recorder/source",
        "recordings_dir": recordings_dir,
        "architecture": "amd64",
        "port": 18080,
        "image": "localhost/integrated-recorder-core:" + COMMIT,
    }


class StableApplicationUpdateDefaultsTests(unittest.TestCase):
    def test_pinned_root_matches_release_verification(self):
        tree = ast.parse(Path(__file__).with_name("verify_stable_assets.py").read_text())
        constants = {
            node.targets[0].id: ast.literal_eval(node.value)
            for node in tree.body
            if isinstance(node, ast.Assign) and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name) and node.targets[0].id in ("KEY_ID", "KEY")
        }
        self.assertEqual(install.OFFICIAL_RELEASE_KEY_ID, constants["KEY_ID"])
        self.assertEqual(install.OFFICIAL_RELEASE_PUBLIC_KEY, constants["KEY"])

    def test_official_stable_enables_signed_updates_with_operator_opt_out(self):
        cfg = deployment_config(version="0.2.6")
        rendered = install.render_compose(cfg)
        self.assertIn(install.OFFICIAL_RELEASE_PUBLIC_KEY, rendered)
        self.assertIn('IR_APPLICATION_AUTO_UPDATE: "${IR_APPLICATION_AUTO_UPDATE:-1}"', rendered)
        self.assertNotIn("IR_RELEASE_BUNDLE_DIR", rendered)
        self.assertNotIn("IR_DEVELOPMENT_UPDATES", rendered)

    def test_preserves_custom_keys_and_refuses_conflicting_root_identity(self):
        cfg = deployment_config(version="0.2.6")
        custom = {"key_id": "operator", "public_key_base64": base64.b64encode(bytes(32)).decode()}
        cfg["release_trusted_keys"] = [custom]
        rendered = install.render_compose(cfg)
        self.assertIn(custom["public_key_base64"], rendered)
        self.assertIn(install.OFFICIAL_RELEASE_PUBLIC_KEY, rendered)
        self.assertEqual(cfg["release_trusted_keys"], [custom])
        self.assertEqual(install.remove_development_trust(
            [{"key_id": "dev-test", "public_key_base64": custom["public_key_base64"]}, custom]), [custom])
        cfg["release_trusted_keys"] = [{**custom, "key_id": install.OFFICIAL_RELEASE_KEY_ID}]
        rendered = install.render_compose(cfg)
        self.assertIn(custom["public_key_base64"], rendered)
        self.assertNotIn(install.OFFICIAL_RELEASE_PUBLIC_KEY, rendered)
        self.assertIn('IR_APPLICATION_AUTO_UPDATE: "0"', rendered)

    def test_full_trust_profile_preserves_keys_and_disables_automatic_updates(self):
        cfg = deployment_config(version="0.2.6")
        keys = [{"key_id": f"operator-{index}", "public_key_base64": base64.b64encode(bytes(32)).decode()}
                for index in range(16)]
        cfg["release_trusted_keys"] = keys
        selected, enabled = install.stable_update_trust(cfg, keys)
        self.assertEqual(selected, keys)
        self.assertFalse(enabled)
        rendered = install.render_compose(cfg)
        self.assertIn('IR_APPLICATION_AUTO_UPDATE: "0"', rendered)
        self.assertNotIn(install.OFFICIAL_RELEASE_PUBLIC_KEY, rendered)

    def test_installer_persists_explicit_opt_out_across_recreation_and_upgrade(self):
        with mock.patch.dict(os.environ, {"IR_APPLICATION_AUTO_UPDATE": "0"}, clear=True):
            preference = install.application_update_preference(None)
        self.assertFalse(preference)
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertFalse(install.application_update_preference({"application_auto_update": preference}))
            self.assertTrue(install.application_update_preference(None))
        cfg = deployment_config(version="0.2.6")
        cfg["application_auto_update"] = preference
        self.assertIn('IR_APPLICATION_AUTO_UPDATE: "0"', install.render_compose(cfg))
        cfg["release"]["version"], cfg["release"]["tag"] = "0.2.7", "v0.2.7"
        self.assertIn('IR_APPLICATION_AUTO_UPDATE: "0"', install.render_compose(cfg))
        with mock.patch.dict(os.environ, {"IR_APPLICATION_AUTO_UPDATE": "1"}, clear=True):
            self.assertTrue(install.application_update_preference(cfg))
        with mock.patch.dict(os.environ, {"IR_APPLICATION_AUTO_UPDATE": "invalid"}, clear=True):
            with self.assertRaises(install.InstallError):
                install.application_update_preference(cfg)

    def test_pending_image_migration_does_not_enable_automatic_updates(self):
        cfg = deployment_config(version="0.2.7")
        cfg["upgrade_bundled_local"] = True
        rendered = install.render_compose(cfg)
        self.assertIn('IR_APPLICATION_AUTO_UPDATE: "0"', rendered)
        self.assertNotIn(install.OFFICIAL_RELEASE_PUBLIC_KEY, rendered)

    def test_automatic_updates_wait_for_the_exact_installer_commit(self):
        cfg = deployment_config(version="0.2.7")
        cfg["upgrade_bundled_local"] = True
        cfg["bundle_upgrade_from"] = {"version": "0.2.6", "commit": COMMIT}
        cfg["install_commit_id"] = "1a" * 16
        rendered = install.render_compose(cfg)
        self.assertIn('IR_INSTALL_COMMIT_ID: "' + cfg["install_commit_id"] + '"', rendered)
        self.assertIn('IR_APPLICATION_AUTO_UPDATE: "${IR_APPLICATION_AUTO_UPDATE:-1}"', rendered)
        self.assertIn(install.OFFICIAL_RELEASE_PUBLIC_KEY, rendered)
        with mock.patch.object(install, "run") as command:
            install.confirm_install_commit("running-image", cfg["install_commit_id"])
            args = command.call_args.args[0]
            self.assertEqual(args[:3], ["docker", "exec", "running-image"])
            self.assertEqual(args[-1], cfg["install_commit_id"])
            self.assertIn('test "$IR_INSTALL_COMMIT_ID" = "$1"', args[-3])
            self.assertIn('mv -f "$tmp" install-commit', args[-3])
            cfg["install_commit_id"] = "invalid"
            with self.assertRaises(install.InstallError):
                install.render_compose(cfg)
            with self.assertRaises(install.InstallError):
                install.confirm_install_commit("running-image", cfg["install_commit_id"])
            command.assert_called_once()
        with mock.patch.object(install, "run", side_effect=install.InstallError("exec failed")) as failed:
            with self.assertRaisesRegex(install.InstallError, "Upgrade committed"):
                install.confirm_install_commit("running-image", "ab" * 16)
            failed.assert_called_once()

    def test_development_prerelease_and_local_inboxes_keep_existing_behavior(self):
        cfg = deployment_config(version="0.2.6-rc.1", channel="prerelease")
        self.assertNotIn("IR_APPLICATION_AUTO_UPDATE", install.render_compose(cfg))
        cfg = deployment_config(version="0.2.6")
        key = {"key_id": "dev-test", "public_key_base64": base64.b64encode(bytes(32)).decode()}
        cfg["dev_updates"] = {"keys": [key], "directory": "/tmp/dev-inbox"}
        rendered = install.render_compose(cfg)
        self.assertIn("IR_RELEASE_BUNDLE_DIR", rendered)
        self.assertNotIn("IR_APPLICATION_AUTO_UPDATE", rendered)
        self.assertNotIn(install.OFFICIAL_RELEASE_PUBLIC_KEY, rendered)
        cfg.pop("dev_updates")
        cfg["release"]["development_branch"] = install.DEV_BRANCH
        cfg["stable_web"] = {"keys": [key], "directory": "/tmp/stable-inbox"}
        rendered = install.render_compose(cfg)
        self.assertIn("/run/ir-stable-0.2.0", rendered)
        self.assertNotIn("IR_APPLICATION_AUTO_UPDATE", rendered)
        self.assertNotIn(install.OFFICIAL_RELEASE_PUBLIC_KEY, rendered)


class InstallOnboardingTests(unittest.TestCase):
    def test_help_starts_with_recording_path_and_local_browser(self):
        help_text = install.cli_parser().format_help()
        self.assertIn("--recordings-dir /absolute/path/to/recordings", help_text)
        self.assertLess(help_text.index("--recordings-dir", help_text.index("options:")), help_text.index("--dev-update-dir", help_text.index("advanced options:")))
        self.assertIn("first Owner account", help_text)

    def test_invalid_recording_paths_explain_the_fix(self):
        with self.assertRaisesRegex(install.InstallError, "absolute path.*Docker host"):
            install.absolute_path("relative/recordings", "recording directory")
        with tempfile.TemporaryDirectory() as temporary:
            file_path = Path(temporary) / "not-a-directory"
            file_path.write_text("preserve", encoding="utf-8")
            with self.assertRaisesRegex(install.InstallError, "not a directory.*--recordings-dir"):
                install.ensure_archive_dir(file_path)
            self.assertEqual(file_path.read_text(encoding="utf-8"), "preserve")

    def test_result_uses_selected_port_and_preserves_existing_owner(self):
        metadata = {
            "release": {"tag": "v0.2.5", "channel": "stable", "commit": COMMIT},
            "image": "test", "state_volume": "state", "recordings_dir": "/archive",
            "container_uid": 10001, "container_gid": 10001, "bind": "127.0.0.1",
            "port": 19080, "owner_setup_required": False,
        }
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            install.print_install_result(Path("/tmp/install"), metadata)
        result = output.getvalue()
        self.assertIn("Open on this computer: http://127.0.0.1:19080/setup", result)
        self.assertIn("Selected HTTP port: 19080", result)
        self.assertIn("ssh -N -L 19080:127.0.0.1:19080 user@server", result)
        self.assertIn("Existing account state was preserved", result)
        self.assertNotIn("Create the first Owner", result)


class ReleaseSelectionTests(unittest.TestCase):
    def test_latest_stable_wins_over_newer_prerelease_and_draft_is_excluded(self):
        releases = [
            release("v2.0.0-rc.1", True, "2025-03-01T00:00:00Z"),
            release("v1.9.0", False, "2025-02-01T00:00:00Z"),
            release("v3.0.0", False, "2025-04-01T00:00:00Z", draft=True),
            release("v1.8.0", False, "2025-01-01T00:00:00Z"),
        ]
        self.assertEqual(install.select_release(releases)["tag_name"], "v1.9.0")

    def test_latest_published_prerelease_is_fallback_when_no_stable_exists(self):
        releases = [
            release("v0.1.0-rc.7", True, "2025-02-01T00:00:00Z"),
            release("v0.1.0-rc.8", True, "2025-03-01T00:00:00Z"),
            release("v0.1.0-rc.9", True, "2025-04-01T00:00:00Z", draft=True),
        ]
        selected = install.select_release(releases)
        self.assertEqual(selected["tag_name"], "v0.1.0-rc.8")
        self.assertEqual(install.channel_for_tag(selected["tag_name"], selected["prerelease"]), "prerelease")

    def test_explicit_published_tag_is_pinned_and_drafts_are_not_installable(self):
        releases = [release("v0.1.0-rc.8", True)]
        self.assertEqual(install.select_release(releases, "v0.1.0-rc.8"), releases[0])
        with self.assertRaises(install.InstallError):
            install.select_release([release("v0.1.0-rc.8", True, draft=True)], "v0.1.0-rc.8")

    def test_optional_api_token_is_scoped_to_official_api_and_never_sent_to_asset_host(self):
        api_response = mock.MagicMock()
        api_response.__enter__.return_value.read.return_value = b"{}"
        anonymous_response = mock.MagicMock()
        anonymous_response.__enter__.return_value.read.return_value = b"asset"
        api_opener = mock.MagicMock()
        api_opener.open.return_value = api_response
        anonymous_opener = mock.MagicMock()
        anonymous_opener.open.return_value = anonymous_response

        with mock.patch.dict(os.environ, {"IR_INSTALL_GITHUB_API_TOKEN": "github-actions-token_123.a~+/=="}), \
             mock.patch.object(install.urllib.request, "build_opener", side_effect=[anonymous_opener, api_opener]):
            api = install.GitHub()
            api.read(install.API_ROOT + "/releases")
            api.read("https://github.com/integrated-recorder/core/releases/download/v1.2.3/release.json")
            api.read("https://api.github.com.evil.example/repos/integrated-recorder/core/releases")
            api.read("https://api.github.com/repos/integrated-recorder/core-evil/releases")
            api.read("https://api.github.com/repos/integrated-recorder/core/../other/repository/releases")

        api_request = api_opener.open.call_args_list[0].args[0]
        self.assertEqual(api_request.get_header("Authorization"), "Bearer github-actions-token_123.a~+/==")
        self.assertIsNone(install._NoRedirectHandler().redirect_request(
            api_request, None, 302, "Found", {},
            "https://github.com/integrated-recorder/core/releases/download/v1.2.3/release.json",
        ))
        self.assertEqual(anonymous_opener.open.call_count, 4)
        for call in anonymous_opener.open.call_args_list:
            request = call.args[0]
            self.assertIsNone(request.get_header("Authorization"))

    def test_api_token_rejects_header_injection_and_invalid_padding(self):
        for token in ("abc\r\nX-Test: x", "a=b", "abc def", "abc\n"):
            with self.subTest(token=token), mock.patch.dict(os.environ, {"IR_INSTALL_GITHUB_API_TOKEN": token}):
                with self.assertRaises(install.InstallError):
                    install.GitHub()

    def test_api_token_is_not_inherited_by_build_or_git_commands(self):
        with mock.patch.dict(os.environ, {"IR_INSTALL_GITHUB_API_TOKEN": "sentinel"}), \
             mock.patch.object(subprocess, "run", return_value=subprocess.CompletedProcess([], 0)) as run:
            install.run(["docker", "compose", "build"])
            self.assertNotIn("IR_INSTALL_GITHUB_API_TOKEN", run.call_args.kwargs["env"])

    def test_public_installer_api_requests_remain_anonymous_without_optional_token(self):
        response = mock.MagicMock()
        response.read.return_value = b"{}"
        opener = mock.MagicMock()
        opener.open.return_value.__enter__.return_value = response
        with mock.patch.dict(os.environ, {}, clear=True), \
             mock.patch.object(install.urllib.request, "build_opener", return_value=opener):
            api = install.GitHub()
            api.read(install.API_ROOT + "/releases")
        request = opener.open.call_args.args[0]
        self.assertIsNone(request.get_header("Authorization"))

    def test_existing_install_is_pinned_unless_upgrade_is_explicit(self):
        pinned = {"tag": "v1.0.0", "commit": COMMIT, "channel": "stable"}
        self.assertEqual(install.pinned_release_decision(pinned, None, None, False), ("preserve-current", pinned))
        with self.assertRaises(install.InstallError):
            install.pinned_release_decision(pinned, None, "v2.0.0", False)
        self.assertEqual(install.pinned_release_decision(pinned, None, None, True), ("select-upgrade", None))

    def test_interrupted_upgrade_is_not_resumed_without_explicit_upgrade(self):
        current = {"tag": "v1.0.0", "commit": COMMIT, "channel": "stable"}
        pending = {"tag": "v2.0.0", "commit": "b" * 40, "channel": "stable"}
        with self.assertRaisesRegex(install.InstallError, "pass --upgrade to resume"):
            install.pinned_release_decision(current, pending, None, False)
        self.assertEqual(
            install.pinned_release_decision(current, pending, "v2.0.0", True),
            ("resume-pending", pending),
        )

        # A newer release may appear while the already activated candidate
        # is pending. Repeating --upgrade must not resolve another target.
        self.assertEqual(
            install.pinned_release_decision(current, pending, None, True),
            ("resume-pending", pending),
        )

    def test_tag_commit_channel_architecture_roles_and_timestamp_are_checked(self):
        selected = release("v0.1.0-rc.8", True)
        candidate = manifest("v0.1.0-rc.8", COMMIT, "prerelease", "arm64")
        data = json.dumps(candidate).encode()
        checked = install.validate_manifest(data, selected, COMMIT, "arm64", BUILD_TIME_GIT)
        self.assertEqual(checked["architecture"], "arm64")
        for bad in (
            manifest("v0.1.0-rc.8", "b" * 40, "prerelease", "arm64"),
            manifest("v0.1.0-rc.8", COMMIT, "stable", "arm64"),
            manifest("v0.1.0-rc.8", COMMIT, "prerelease", "amd64"),
            manifest("v0.1.0-rc.8", COMMIT, "prerelease", "arm64", "2025-04-05T06:07:09Z"),
        ):
            with self.assertRaises(install.InstallError):
                install.validate_manifest(json.dumps(bad).encode(), selected, COMMIT, "arm64", BUILD_TIME_GIT)

    def test_manifest_schema_and_signing_key_id_are_validated(self):
        selected = release("v0.1.0-rc.8", True)
        for bad in (
            dict(manifest("v0.1.0-rc.8", COMMIT, "prerelease"), manifest_schema_version=2),
            dict(manifest("v0.1.0-rc.8", COMMIT, "prerelease"), key_id="../untrusted"),
        ):
            with self.assertRaises(install.InstallError):
                install.validate_manifest(json.dumps(bad).encode(), selected, COMMIT, "amd64", BUILD_TIME_GIT)

    def test_compose_injects_release_labels_for_rc8_dockerfile_without_final_labels(self):
        config = deployment_config(version="0.1.0-rc.8", channel="prerelease")
        config["release"].update(tag="v0.1.0-rc.8", build_time=BUILD_TIME_GIT)
        config.update(bind="127.0.0.1", tls=None)
        # RC8's final stage ended at ENTRYPOINT and had no LABEL declarations.
        rc8_final_stage = "FROM alpine:3.21\nUSER 10001:10001\nENTRYPOINT [\"/usr/local/bin/runtime-host\"]\n"
        self.assertNotIn("LABEL", rc8_final_stage)
        rendered = install.render_compose(config)
        self.assertIn("      labels:\n        org.opencontainers.image.source:", rendered)
        for value in ("0.1.0-rc.8", COMMIT, BUILD_TIME_GIT, "prerelease"):
            self.assertIn(f'"{value}"', rendered)
        for argument in ("VERSION", "COMMIT", "BUILD_TIME", "RELEASE_CHANNEL"):
            self.assertIn(f"        {argument}:", rendered)

    def test_compose_passes_exact_prior_bundle_identity_only_when_upgrade_is_explicit(self):
        config = deployment_config(version="0.1.0-rc.10-diagnostic", channel="prerelease")
        prior_commit = "9" * 40
        config["bundle_upgrade_from"] = {"version": "0.1.0-rc.9", "commit": prior_commit}
        rendered = install.render_compose(config)
        self.assertIn('IR_IMAGE_BUNDLE_UPGRADE_FROM_VERSION: "0.1.0-rc.9"', rendered)
        self.assertIn(f'IR_IMAGE_BUNDLE_UPGRADE_FROM_COMMIT: "{prior_commit}"', rendered)
        self.assertIn('VERSION: "0.1.0-rc.10-diagnostic"', rendered)

        config.pop("bundle_upgrade_from")
        self.assertNotIn("IR_IMAGE_BUNDLE_UPGRADE_FROM_", install.render_compose(config))

    def test_installer_bundle_provenance_requires_complete_official_image_metadata(self):
        metadata = deployment_config()
        metadata["repository"] = install.REPOSITORY
        metadata["source_dir"] = "/tmp/pinned-source"
        self.assertEqual(install.previous_image_bundle_identity(metadata), {"version": "1.2.3", "commit": COMMIT})
        for field, value in (
            ("repository", "somewhere-else/core"),
            ("image", "untrusted/image:tag"),
            ("source_dir", ""),
        ):
            altered = dict(metadata)
            altered[field] = value
            with self.subTest(field=field):
                self.assertIsNone(install.previous_image_bundle_identity(altered))

    def test_candidate_generation_classification_prevents_unsafe_image_rollback(self):
        release_data = {"version": "0.1.0-rc.10", "commit": "a" * 40}
        active = {"version": "0.1.0-rc.10", "commit": "A" * 40, "state": "active"}
        self.assertEqual(install.classify_active_generation({"active_generation_id": "g", "generations": {"g": active}}, release_data), "committed")
        previous = {"version": "0.1.0-rc.9", "commit": "9" * 40, "state": "active"}
        self.assertEqual(install.classify_active_generation({"active_generation_id": "g", "generations": {"g": previous}}, release_data), "uncommitted")
        self.assertEqual(install.classify_active_generation({"generations": {}}, release_data), "unknown")

    def test_candidate_generation_state_reads_only_the_generation_registry(self):
        release_data = {"version": "0.1.0-rc.10", "commit": "a" * 40}
        snapshot = {"active_generation_id": "g", "generations": {"g": dict(release_data, state="active")}}
        result = subprocess.CompletedProcess([], 0, json.dumps(snapshot), "")
        with mock.patch.object(install, "run", return_value=result) as run_command:
            state = install.candidate_generation_state(Path("compose.pending.yaml"), release_data)
        self.assertEqual(state, "committed")
        self.assertEqual(run_command.call_args.args[0][-2:], ["archiver", "/data/runtime/state/generations.json"])

    def test_readiness_failure_restores_previous_only_before_activation_and_retries(self):
        for generation_state in ("committed", "unknown", "uncommitted"):
            with self.subTest(generation_state=generation_state), tempfile.TemporaryDirectory(
                prefix=f"installer {generation_state} activation retry "
            ) as root:
                install_dir = Path(root) / "deployment"
                archive = Path(root) / "recordings"
                source = install_dir / "source" / ("b" * 40)
                install_dir.mkdir()
                archive.mkdir()
                source.mkdir(parents=True)
                (source / ".git").mkdir()
                source_marker = source / "source-marker"
                source_marker.write_text("pinned candidate source", encoding="utf-8")
                archive_marker = archive / "archive-marker.bin"
                archive_marker.write_bytes(b"canonical archive remains untouched")
                state_marker = install_dir / "persistent-volume-marker.bin"
                state_marker.write_bytes(b"application state remains untouched")

                previous_commit = "9" * 40
                previous_release = {
                    "tag": "v0.1.0-rc.11", "source": install.REPOSITORY_SOURCE,
                    "version": "0.1.0-rc.11", "commit": previous_commit,
                    "build_time": BUILD_TIME_GIT, "channel": "prerelease",
                    "architecture_manifest": "amd64", "manifest_identity_checked": True,
                    "manifest_signature_independently_verified": False,
                }
                candidate_release = {
                    "tag": "v0.1.0-rc.12", "source": install.REPOSITORY_SOURCE,
                    "version": "0.1.0-rc.12", "commit": "b" * 40,
                    "build_time": BUILD_TIME_GIT, "channel": "prerelease",
                    "architecture_manifest": "amd64", "manifest_identity_checked": True,
                    "manifest_signature_independently_verified": False,
                }
                current = {
                    "schema_version": 1, "repository": install.REPOSITORY,
                    "release": previous_release, "recordings_dir": str(archive),
                    "port": 18080, "https_port": 18443, "bind": "127.0.0.1",
                    "architecture": "amd64", "compose_project": install.COMPOSE_PROJECT,
                    "state_volume": install.STATE_VOLUME, "source_dir": str(install_dir / "source" / previous_commit),
                    "image": f"localhost/integrated-recorder-core:{previous_commit}",
                    "container_uid": install.CONTAINER_UID, "container_gid": install.CONTAINER_GID,
                }
                candidate = {
                    "schema_version": 1, "repository": install.REPOSITORY,
                    "release": candidate_release, "recordings_dir": str(archive),
                    "port": 18080, "https_port": 18443, "bind": "127.0.0.1",
                    "architecture": "amd64", "compose_project": install.COMPOSE_PROJECT,
                    "state_volume": install.STATE_VOLUME, "source_dir": str(source),
                    "image": f"localhost/integrated-recorder-core:{candidate_release['commit']}",
                    "container_uid": install.CONTAINER_UID, "container_gid": install.CONTAINER_GID,
                    "compose_started": True,
                    "bundle_upgrade_from": {"version": previous_release["version"], "commit": previous_commit},
                }
                metadata_path = install_dir / "deployment.json"
                pending_path = install_dir / "deployment.pending.json"
                old_compose = install_dir / "compose.yaml"
                candidate_compose = install_dir / "compose.pending.yaml"
                install.write_metadata(metadata_path, current)
                install.write_metadata(pending_path, candidate)
                old_compose.write_text("previous Compose definition", encoding="utf-8")
                args = install.cli_parser().parse_args([
                    "--install-dir", str(install_dir), "--recordings-dir", str(archive),
                    "--upgrade", "--version", candidate_release["tag"],
                ])
                ready_status = {
                    "state": "ready", "administrator_configured": True, "auth_disabled": False,
                    "version": candidate_release["version"], "release_channel": "prerelease",
                }
                readiness = mock.Mock(side_effect=[
                    install.InstallError("injected readiness failure after activation"), ready_status,
                ])
                run_calls = []

                def fake_run(argv, **kwargs):
                    run_calls.append(list(argv))
                    return identity_run(argv, **kwargs)

                with mock.patch.object(install, "docker_preflight", return_value="amd64"), \
                     mock.patch.object(install, "live_rollback_image", return_value=IMAGE_ID), \
                     mock.patch.object(install, "existing_archive_volume", return_value=None), \
                     mock.patch.object(install, "verify_existing_state_volume"), \
                     mock.patch.object(install, "prepare_source", return_value=(source, BUILD_TIME_GIT)) as prepare, \
                     mock.patch.object(install, "verify_image_labels"), \
                     mock.patch.object(install, "verify_image_binaries"), \
                     mock.patch.object(install, "verify_peer_ice_secret_access"), \
                     mock.patch.object(install, "probe_archive_permissions"), \
                     mock.patch.object(install, "candidate_generation_state", return_value=generation_state) as inspect_generation, \
                     mock.patch.object(install, "wait_for_runtime", readiness), \
                     mock.patch.object(install, "bind_port_available", return_value=True), \
                     mock.patch.object(install, "network_settings", return_value=("127.0.0.1", 18443)), \
                     mock.patch.object(install, "run", side_effect=fake_run):
                    with self.assertRaisesRegex(install.InstallError, "after activation"):
                        install.install(args)

                    inspect_generation.assert_called_once()
                    self.assertEqual(inspect_generation.call_args.args[1], {
                        "tag": candidate_release["tag"], "source": install.REPOSITORY_SOURCE,
                        "version": candidate_release["version"], "commit": candidate_release["commit"],
                        "build_time": BUILD_TIME_GIT, "channel": "prerelease",
                        "architecture_manifest": "amd64", "manifest_identity_checked": True,
                        "manifest_signature_independently_verified": False,
                    })
                    previous_restarted = any(
                        len(call) > 2 and call[0] == "docker" and call[1] == "compose"
                        and str(old_compose.resolve()) in call and "up" in call
                        for call in run_calls
                    )
                    self.assertEqual(previous_restarted, generation_state == "uncommitted",
                                     "previous Compose may restart only before activation")
                    pending_after_failure = install.read_pending(pending_path)
                    self.assertTrue(pending_after_failure["compose_started"])
                    self.assertEqual(pending_after_failure["release"], candidate_release)
                    self.assertEqual(install.load_metadata(metadata_path)["release"], previous_release)
                    self.assertIn('VERSION: "0.1.0-rc.12"', candidate_compose.read_text(encoding="utf-8"))
                    self.assertEqual(old_compose.read_text(encoding="utf-8"), "previous Compose definition")
                    self.assertEqual(source_marker.read_text(encoding="utf-8"), "pinned candidate source")
                    self.assertEqual(archive_marker.read_bytes(), b"canonical archive remains untouched")
                    self.assertEqual(state_marker.read_bytes(), b"application state remains untouched")

                    # The same explicit pinned request resumes the pending
                    # candidate. It does not query GitHub or select a new tag.
                    install.install(args)

                self.assertEqual(prepare.call_count, 2)
                for prepare_call in prepare.call_args_list:
                    self.assertEqual(prepare_call.args[:3], (
                        install_dir.resolve(), {"tag": candidate_release["tag"]}, candidate_release["commit"],
                    ))
                self.assertEqual(readiness.call_count, 2)
                self.assertIsNone(install.read_pending(pending_path))
                installed = install.load_metadata(metadata_path)
                self.assertEqual(installed["release"], candidate_release)
                self.assertEqual(installed["recordings_dir"], str(archive.resolve()))
                self.assertEqual(source_marker.read_text(encoding="utf-8"), "pinned candidate source")
                self.assertEqual(archive_marker.read_bytes(), b"canonical archive remains untouched")
                self.assertEqual(state_marker.read_bytes(), b"application state remains untouched")
                self.assertTrue(any(
                    len(call) > 2 and call[0] == "docker" and call[1] == "compose"
                    and str(candidate_compose.resolve()) in call and "up" in call
                    for call in run_calls
                ), "pinned candidate was not started again during recovery")

    def test_direct_tls_ports_are_mapped_to_runtime_host_without_proxy_container(self):
        config = deployment_config()
        config.update(bind="0.0.0.0", https_port=18443)
        rendered = install.render_compose(config)
        self.assertIn('host_ip: "0.0.0.0"', rendered)
        self.assertIn('target: 8443\n        published: "18443"', rendered)
        self.assertIn('IR_HTTPS_LISTEN_ADDR: ":8443"', rendered)
        self.assertIn('IR_HTTPS_PUBLIC_PORT: "18443"', rendered)
        self.assertIn('IR_HTTP_PUBLIC_PORT: "18080"', rendered)
        self.assertNotIn("caddy:", rendered.lower())
        self.assertNotIn("COOKIE_SECURE: \"1\"", rendered)

    def test_identity_network_pins_survive_source_removal_and_fail_closed(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "public network.json"
            parser = install.cli_parser()
            args = parser.parse_args(["--identity-network-config", str(path)])
            config = {
                "discovery": ["https://a.example.test", "https://b.example.test:443"],
                "threshold": 2,
                "witnesses": [
                    {"url": f"https://w{index}.example.test",
                     "public_key": base64.urlsafe_b64encode(bytes([index]) * 32).decode().rstrip("=")}
                    for index in range(1, 4)
                ],
            }
            path.write_text(json.dumps(config))
            pinned = install.identity_network_settings(args, None)
            path.unlink()
            deployment = {**deployment_config(), "identity_network": pinned}
            self.assertEqual(install.identity_network_settings(parser.parse_args([]), deployment), config)
            compose = install.render_compose(deployment)
            self.assertIn('IR_DISCOVERY_PROVIDERS: "https://a.example.test,https://b.example.test:443"', compose)
            line = next(row for row in compose.splitlines() if "IR_IDENTITY_WITNESS_CONFIG:" in row)
            self.assertEqual(json.loads(json.loads(line.split(": ", 1)[1])),
                             {"threshold": 2, "witnesses": config["witnesses"]})
            self.assertNotIn(str(path), compose)
            self.assertNotIn("IR_IDENTITY_WITNESS_CONFIG", install.render_compose(deployment_config()))
            self.assertEqual(install.identity_network_settings(parser.parse_args(["--disable-identity-network"]), deployment), {})
            first, second, _ = config["witnesses"]
            four = [*config["witnesses"], {
                "url": "https://w4.example.test",
                "public_key": base64.urlsafe_b64encode(bytes([4]) * 32).decode().rstrip("="),
            }]
            majority = {**config, "threshold": 3, "witnesses": four}
            path.write_text(json.dumps(majority))
            self.assertEqual(install.identity_network_settings(args, None), majority)
            for invalid in (
                {"witnesses": four},
                {"threshold": 1}, {"threshold": True}, {"threshold": 4},
                {"private_key": "not-for-compose"},
                {"discovery": ["https://a.example.test", "https://A.example.test:8443"]},
                {"discovery": ["http://a.example.test", "https://b.example.test"]},
                {"discovery": ["https://a.example.test", "https://b.example.test?token=not-for-compose"]},
                {"witnesses": [first, {**second, "public_key": first["public_key"]}]},
                {"witnesses": [first, {**second, "url": "https://a.example.test"}]},
                {"witnesses": [first, {**second, "public_key": second["public_key"] + "="}]},
                {"witnesses": [first, {**second, "private_key": "not-for-compose"}]},
            ):
                value = {**config, **invalid}
                path.write_text(json.dumps(value))
                with self.assertRaises(install.InstallError) as failure:
                    install.identity_network_settings(args, None)
                self.assertNotIn("not-for-compose", str(failure.exception))
                with self.assertRaises(install.InstallError):
                    install.identity_network_settings(parser.parse_args([]), {"identity_network": value})
            path.write_text('{"threshold":3,' + json.dumps(config)[1:])
            with self.assertRaises(install.InstallError):
                install.identity_network_settings(args, None)

    def test_optional_peer_ice_settings_are_persisted_and_secret_is_read_only_mounted(self):
        with tempfile.TemporaryDirectory() as root:
            secret_path = Path(root) / "turn-rest-secret"
            secret_path.write_text("synthetic-coturn-rest-secret-material-0123456789\n", encoding="utf-8")
            secret_path.chmod(0o600)
            args = install.cli_parser().parse_args([
                "--recordings-dir", "/tmp/records",
                "--peer-stun-urls", "stun:stun.example.test:3478",
                "--peer-turn-urls", "turn:turn.example.test:3478?transport=udp,turns:turn.example.test:5349?transport=tcp",
                "--peer-turn-secret-file", str(secret_path),
                "--peer-turn-credential-ttl", "4m",
                "--peer-ice-relay-only",
            ])
            selected = install.peer_ice_settings(args, None)
            self.assertEqual(selected["turn_urls"], [
                "turn:turn.example.test:3478?transport=udp",
                "turns:turn.example.test:5349?transport=tcp",
            ])
            config = deployment_config()
            config["peer_ice"] = selected
            rendered = install.render_compose(config)
            self.assertIn('IR_PEER_TURN_SHARED_SECRET_FILE: "/run/secrets/ir-peer-turn-secret"', rendered)
            self.assertIn('IR_PEER_ICE_RELAY_ONLY: "true"', rendered)
            self.assertIn('source: "' + str(secret_path.resolve()) + '"', rendered)
            self.assertIn('target: "/run/secrets/ir-peer-turn-secret"', rendered)
            self.assertIn("        read_only: true", rendered)
            self.assertNotIn("synthetic-coturn-rest-secret-material", rendered)

            rerun = install.cli_parser().parse_args(["--recordings-dir", "/tmp/records"])
            preserved = install.peer_ice_settings(rerun, {"peer_ice": selected})
            self.assertEqual(preserved, selected)
            disabled = install.cli_parser().parse_args(["--recordings-dir", "/tmp/records", "--disable-peer-ice"])
            self.assertEqual(install.peer_ice_settings(disabled, {"peer_ice": selected}), {})

    def test_ice_uri_contract_matches_peer_runtime(self):
        parser = install.cli_parser()
        for value in ("stun://relay.example", "stun://relay.example/private", "stun:relay.example:",
                      "stun:[::1", "stun:bad host", "stun:relay.example?private=", "stun:relay.example#",
                      "stun:relay.example\n.test", "stun:bad$host", "stuns:relay.example"):
            with self.subTest(value=value):
                with self.assertRaises(install.InstallError) as caught:
                    install.peer_ice_settings(parser.parse_args(["--peer-stun-urls", value]), None)
                self.assertNotIn(value, str(caught.exception))
        for query in ("?transport=tcp&token=", "?transport=&transport=tcp", "?transport=udp&", "?transport="):
            with self.subTest(query=query), self.assertRaises(install.InstallError):
                install.parse_ice_urls("turn:relay.example" + query, ("turn", "turns"), "TURN")
        valid = ["stun:relay.example", "stun:[2001:db8::1]:3478", "stun:127.0.0.1:3478"]
        saved = install.peer_ice_settings(parser.parse_args(["--peer-stun-urls", ",".join(valid)]), None)
        self.assertEqual(saved["stun_urls"], valid)
        self.assertEqual(install.peer_ice_settings(parser.parse_args([]), {"peer_ice": saved}), saved)
        prior = {"peer_ice": {"stun_urls": ["stun://relay.example"]}}
        with self.assertRaises(install.InstallError):
            install.peer_ice_settings(parser.parse_args([]), prior)
        self.assertEqual(install.peer_ice_settings(parser.parse_args(["--peer-stun-urls", ",".join(valid)]), prior), saved)

    def test_peer_ice_configuration_rejects_untrusted_urls_and_incomplete_turn_setup(self):
        for arguments in (
            ["--peer-turn-urls", "turn:user:pass@turn.example.test:3478"],
            ["--peer-turn-urls", "turn:turn.example.test:3478"],
            ["--peer-turn-urls", "turn:turn.example.test:3478", "--peer-turn-secret-file", "/missing/secret"],
            ["--peer-ice-relay-only"],
            ["--peer-turn-urls", "turn:turn.example.test:3478", "--peer-turn-secret-file", "/tmp/key", "--peer-turn-credential-ttl", "11m"],
        ):
            with self.subTest(arguments=arguments), tempfile.TemporaryDirectory() as root:
                args = install.cli_parser().parse_args(["--recordings-dir", "/tmp/records", *arguments])
                with self.assertRaises(install.InstallError):
                    install.peer_ice_settings(args, None)

    def test_turn_file_limit_before_trimming_and_explicit_rotation(self):
        with tempfile.TemporaryDirectory() as root:
            secret = Path(root) / "turn-secret"
            secret.write_bytes(b"x" * 1023 + b"\n")
            secret.chmod(0o600)
            base = ["--recordings-dir", "/tmp/records"]
            args = install.cli_parser().parse_args(base + [
                "--peer-turn-urls", "turn:relay.example.test:3478",
                "--peer-turn-secret-file", str(secret),
            ])
            prior = {"peer_ice": install.peer_ice_settings(args, None)}
            retry = install.cli_parser().parse_args(base)
            for content in (b"x" * 1024 + b"\n", b"x" * 32 + b" " * 1024 + b"y"):
                secret.write_bytes(content)
                with self.subTest(length=len(content)), self.assertRaises(install.InstallError):
                    install.peer_ice_settings(retry, prior)
            secret.unlink()
            with self.assertRaises(install.InstallError):
                install.peer_ice_settings(retry, prior)
            replacement = Path(root) / "rotated"
            replacement.write_bytes(b"y" * 32)
            replacement.chmod(0o600)
            alias = Path(root) / "secret-link"
            alias.symlink_to(replacement)
            with self.assertRaises(install.InstallError):
                install.peer_ice_settings(install.cli_parser().parse_args(
                    base + ["--peer-turn-secret-file", str(alias)]), prior)
            rotate = install.cli_parser().parse_args(base + ["--peer-turn-secret-file", str(replacement)])
            updated = install.peer_ice_settings(rotate, prior)
            self.assertEqual(updated["turn_secret_file"], str(replacement.resolve()))
            self.assertEqual(updated["turn_urls"], prior["peer_ice"]["turn_urls"])
            self.assertEqual(prior["peer_ice"]["turn_secret_file"], str(secret.resolve()))

    def test_turn_secret_readability_is_checked_as_the_compose_service_user(self):
        config = deployment_config()
        config["peer_ice"] = {"turn_urls": ["turn:turn.example.test:3478"], "turn_secret_file": "/tmp/private-turn-secret"}
        with mock.patch.object(install, "run", return_value=subprocess.CompletedProcess([], 0, "peer-turn-ok\n", "")) as run:
            install.verify_peer_ice_secret_access(Path("compose.yaml"), config)
        command = run.call_args.args[0]
        self.assertIn("--no-deps", command)
        self.assertIn("/opt/integrated-recorder/initial/control-plane", command)
        self.assertIn("--check-peer-turn", command)
        with mock.patch.object(install, "run", return_value=subprocess.CompletedProcess([], 0, "", "")):
            with self.assertRaises(install.InstallError):
                install.verify_peer_ice_secret_access(Path("compose.yaml"), config)
        with mock.patch.object(install, "run", return_value=subprocess.CompletedProcess([], 1, "", "")):
            with self.assertRaisesRegex(install.InstallError, "container UID:GID 10001:10001"):
                install.verify_peer_ice_secret_access(Path("compose.yaml"), config)

    def test_network_options_are_persisted_and_existing_defaults_are_preserved(self):
        parser = install.cli_parser()
        with tempfile.TemporaryDirectory() as root:
            args = parser.parse_args(["--recordings-dir", "/tmp/records", "--bind", "0.0.0.0"])
            with mock.patch.object(install, "bind_port_available", return_value=True):
                bind, tls_port = install.network_settings(args, None, Path(root))
            self.assertEqual(bind, "0.0.0.0")
            self.assertTrue(1 <= tls_port <= 65535)
            args = parser.parse_args(["--recordings-dir", "/tmp/records"])
            bind, tls_port = install.network_settings(args, {"bind": "192.0.2.10", "https_port": 18443}, Path(root))
            self.assertEqual(bind, "192.0.2.10")
            self.assertEqual(tls_port, 18443)

    def test_network_port_is_reselected_when_existing_install_changes_bind_address(self):
        args = install.cli_parser().parse_args(["--recordings-dir", "/tmp/records", "--bind", "100.78.57.60"])
        seen = []

        def available(bind, port):
            seen.append((bind, port))
            return True

        with mock.patch.object(install, "bind_port_available", side_effect=available):
            bind, tls_port = install.network_settings(
                args, {"bind": "127.0.0.1", "https_port": 18443}, Path("/tmp")
            )
        self.assertEqual(bind, "100.78.57.60")
        self.assertEqual(tls_port, install.CONTAINER_HTTPS_PORT)
        self.assertEqual(seen, [("100.78.57.60", install.CONTAINER_HTTPS_PORT)])

    def test_https_port_is_user_configurable(self):
        args = install.cli_parser().parse_args(["--recordings-dir", "/tmp/x", "--https-port", "19443"])
        with mock.patch.object(install, "bind_port_available", return_value=True):
            bind, tls_port = install.network_settings(args, None, Path("/tmp"))
        self.assertEqual(bind, "127.0.0.1")
        self.assertEqual(tls_port, 19443)

    def test_exact_tag_checkout_is_verified_against_the_selected_sha(self):
        with tempfile.TemporaryDirectory() as root:
            root_path = Path(root)
            source = root_path / "origin"
            bare = root_path / "official.git"
            install_dir = root_path / "install"
            source.mkdir()
            subprocess.run(["git", "init", str(source)], check=True, capture_output=True)
            subprocess.run(["git", "-C", str(source), "config", "user.name", "Installer Test"], check=True)
            subprocess.run(["git", "-C", str(source), "config", "user.email", "installer@example.test"], check=True)
            (source / "Dockerfile").write_text("FROM scratch\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(source), "add", "Dockerfile"], check=True)
            subprocess.run(["git", "-C", str(source), "commit", "-m", "fixture"], check=True, capture_output=True)
            subprocess.run(["git", "-C", str(source), "tag", "v1.2.3"], check=True)
            subprocess.run(["git", "clone", "--bare", str(source), str(bare)], check=True, capture_output=True)
            expected = subprocess.run(
                ["git", "-C", str(source), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
            ).stdout.strip()
            with mock.patch.object(install, "REPOSITORY_URL", str(bare)):
                checkout, build_time = install.prepare_source(install_dir, {"tag": "v1.2.3"}, expected, mock.Mock())
                self.assertEqual(subprocess.run(
                    ["git", "-C", str(checkout), "rev-parse", "HEAD"],
                    check=True, capture_output=True, text=True,
                ).stdout.strip(), expected)
                self.assertIsNotNone(install.parse_timestamp(build_time).tzinfo)
                with self.assertRaises(install.InstallError):
                    install.prepare_source(install_dir, {"tag": "v1.2.3"}, "0" * 40, mock.Mock())


class DevelopmentInstallerTests(unittest.TestCase):
    def test_explicit_dev_pin_is_not_a_version_or_branch(self):
        for invalid in ("", "HEAD", COMMIT[:12], "v0.1.0-rc.12", "x" * 40):
            with self.assertRaises(install.InstallError):
                install.development_pin(invalid)
        with self.assertRaises(SystemExit), mock.patch("sys.stderr"):
            install.cli_parser().parse_args(["--dev-commit", COMMIT, "--version", "v0.1.0-rc.12"])

    def test_exact_development_branch_checkout_and_cache(self):
        with tempfile.TemporaryDirectory() as root:
            repo = Path(root) / "origin"
            subprocess.run(["git", "init", "-q", "-b", install.DEV_BRANCH, str(repo)], check=True)
            def git(*args):
                return install.git_output(repo, "-c", "user.name=Fixture", "-c", "user.email=test@example.org", *args)
            git("commit", "--allow-empty", "-m", "baseline")
            base = git("rev-parse", "HEAD")
            git("commit", "--allow-empty", "-m", "later")
            git("checkout", "-b", "unrelated", base)
            git("commit", "--allow-empty", "-m", "not on candidate branch")
            other = git("rev-parse", "HEAD")
            with mock.patch.object(install, "DEV_BASE", base), mock.patch.object(install, "REPOSITORY_URL", str(repo)):
                with self.assertRaisesRegex(install.InstallError, "official v0.2 branch"):
                    install.development_source(Path(root), other)
                checkout, stamp = install.development_source(Path(root), base)
                self.assertEqual(stamp, git("show", "-s", "--format=%cI", base))
                self.assertEqual(install.git_output(checkout, "rev-parse", "HEAD"), base)
                self.assertEqual(install.development_source(Path(root), base), (checkout, stamp))
                (checkout / "Dockerfile").write_text("FROM scratch")
                with self.assertRaisesRegex(install.InstallError, "changed"):
                    install.development_source(Path(root), base)

    def test_fresh_dev_retry_and_pin_are_separate_from_published_releases(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)
            target = path / "deployment"
            common = ["--install-dir", str(target), "--recordings-dir", str(path / "archive")]
            parse = install.cli_parser().parse_args
            dev = parse(common + ["--dev-commit", COMMIT])
            status = {"state": "uninitialized", "auth_disabled": False, "administrator_configured": False}
            with mock.patch.object(install, "docker_preflight", return_value="amd64"), \
                 mock.patch.object(install, "network_settings", return_value=("127.0.0.1", 8443)), \
                 mock.patch.object(install, "bind_port_available", return_value=True), \
                 mock.patch.object(install, "existing_archive_volume", return_value=None), \
                 mock.patch.object(install, "verify_existing_state_volume"), \
                 mock.patch.object(install, "docker_existing_installation", return_value=None), \
                 mock.patch.object(install, "development_source", return_value=(path, BUILD_TIME_GIT)), \
                 mock.patch.object(install, "prepare_release", side_effect=AssertionError("published path")), \
                 mock.patch.object(install, "prepare_source", side_effect=AssertionError("tag fetch")), \
                 mock.patch.object(install, "live_rollback_image", return_value=IMAGE_ID), \
                 mock.patch.object(install, "run", side_effect=identity_run), mock.patch.object(install, "probe_archive_permissions"), \
                 mock.patch.object(install, "verify_image_labels") as labels, \
                 mock.patch.object(install, "verify_image_binaries") as binaries, \
                 mock.patch.object(install, "wait_for_runtime", side_effect=[install.InstallError("fault"), status, status]):
                with self.assertRaisesRegex(install.InstallError, "fault"):
                    install.install(dev)
                pending = install.read_pending(target / "deployment.pending.json")
                self.assertFalse(pending["release"]["manifest_identity_checked"])
                self.assertEqual(pending["release"]["version"], "0.2.0-dev.g" + COMMIT)
                with self.assertRaisesRegex(install.InstallError, "pending"):
                    install.install(parse(common + ["--upgrade", "--dev-commit", "b" * 40]))
                for _ in range(2):
                    install.install(parse(common))
                    current = install.load_metadata(target / "deployment.json")
                    self.assertEqual(current["release"], pending["release"])
                self.assertEqual(labels.call_count, 3)
                self.assertEqual(binaries.call_count, 3)
                with self.assertRaisesRegex(install.InstallError, "downgrade"):
                    install.install(parse(common + ["--upgrade", "--version", "v0.1.0-rc.12"]))
                current["release"]["commit"] = "b" * 40
                install.write_metadata(target / "deployment.json", current)
                with self.assertRaises(install.InstallError):
                    install.load_metadata(target / "deployment.json")


class ComposeAndInstallSafetyTests(unittest.TestCase):
    def test_upgrade_never_discards_or_adopts_unknown_live_release_trust(self):
        custom = {"key_id": "operator", "public_key_base64": base64.b64encode(bytes(32)).decode()}
        raw = json.dumps("IR_RELEASE_TRUSTED_KEYS_JSON=" + json.dumps([custom]))
        with mock.patch.object(install, "run", return_value=mock.Mock(stdout=raw)) as inspect:
            with self.assertRaisesRegex(install.InstallError, "Live release trust") as caught:
                install.check_live_release_trust("running", {})
            self.assertNotIn(custom["public_key_base64"], str(caught.exception))
            self.assertIn("IR_RELEASE_TRUSTED_KEYS_JSON", inspect.call_args.args[0][3])
            install.check_live_release_trust("running", {"release_trusted_keys": [custom]})
        with mock.patch.object(install, "run", return_value=mock.Mock(stdout=raw + "\n" + raw)):
            with self.assertRaisesRegex(install.InstallError, "Cannot verify"):
                install.check_live_release_trust("running", {})

    def test_live_image_identity_is_captured_and_drift_is_rejected(self):
        current = {"image": "localhost/integrated-recorder-core:" + COMMIT}
        def results(image_id=IMAGE_ID, tagged=IMAGE_ID, configured=None):
            return [subprocess.CompletedProcess([], 0, value, "") for value in (
                "container", json.dumps(image_id), json.dumps(configured or current["image"]), "", tagged)]
        with mock.patch.object(install, "run", side_effect=results()):
            self.assertEqual(install.live_rollback_image(Path("/unused"), current), IMAGE_ID)
        with mock.patch.object(install, "run", side_effect=results(tagged="sha256:" + "b" * 64)):
            with self.assertRaisesRegex(install.InstallError, "tag has moved"):
                install.live_rollback_image(Path("/unused"), current)
        with mock.patch.object(install, "run", side_effect=results(tagged="sha256:" + "b" * 64)), \
             mock.patch.object(install, "verify_image_labels") as labels, \
             mock.patch.object(install, "verify_image_binaries") as binaries:
            current["release"] = deployment_config()["release"]
            self.assertEqual(install.live_rollback_image(Path("/unused"), current, expected_id=IMAGE_ID), IMAGE_ID)
            labels.assert_called_once_with(IMAGE_ID, current["release"])
            binaries.assert_called_once_with(IMAGE_ID, current["release"])
        with mock.patch.object(install, "run", side_effect=results()):
            with self.assertRaisesRegex(install.InstallError, "live image differs"):
                install.live_rollback_image(Path("/unused"), current, expected_id="sha256:" + "b" * 64)
        pending = {"rollback_image_id": IMAGE_ID, "candidate_image_id": "sha256:" + "b" * 64,
                   "image": "candidate"}
        with mock.patch.object(install, "run", side_effect=results(
                image_id=pending["candidate_image_id"], configured="candidate")):
            self.assertEqual(install.live_rollback_image(Path("/unused"), current, pending), IMAGE_ID)

    def test_completed_stable_transition_retires_offline_update_source(self):
        cfg = deployment_config(version="0.2.1")
        cfg["stable_web"] = {"keys": [{"key_id": "official"}], "directory": "/tmp/old-package"}
        stable = install.render_compose(cfg)
        self.assertIn("official", stable)
        self.assertNotIn("IR_RELEASE_BUNDLE_DIR", stable)
        self.assertNotIn("/tmp/old-package", stable)
        cfg["release"]["development_branch"] = install.DEV_BRANCH
        self.assertIn("IR_RELEASE_BUNDLE_DIR", install.render_compose(cfg))

    def test_bundled_local_opt_in_requires_explicit_transition(self):
        cfg = deployment_config(version="0.2.1")
        cfg["upgrade_bundled_local"] = True
        self.assertNotIn("IR_UPGRADE_BUNDLED_LOCAL", install.render_compose(cfg))
        cfg["bundle_upgrade_from"] = {"version": "0.2.0", "commit": COMMIT}
        self.assertIn('IR_UPGRADE_BUNDLED_LOCAL: "1"', install.render_compose(cfg))
        cfg.pop("upgrade_bundled_local")
        self.assertNotIn("IR_UPGRADE_BUNDLED_LOCAL", install.render_compose(cfg))

    def test_preserve_named_archive_and_reject_volume_switch(self):
        config = deployment_config()
        mounts = [{"Destination": "/data", "Name": install.STATE_VOLUME},
                  {"Destination": "/data/recordings", "Type": "volume", "Name": "live-nfs", "RW": True}]
        ports = {"8080/tcp": [{"HostIp": "127.0.0.1", "HostPort": "18080"}],
                 "8443/tcp": [{"HostIp": "127.0.0.1", "HostPort": "8443"}]}
        def discover():
            with mock.patch.object(install, "run", side_effect=[
                mock.Mock(stdout=value) for value in ("abc", json.dumps(mounts), json.dumps(ports), "live-nfs")]):
                return install.existing_archive_volume(config, None)
        self.assertEqual(discover(), "live-nfs")
        config["recordings_volume"] = "live-nfs"
        for rendered in (install.render_compose(config),
                         install.render_permission_probe("image", Path("/ignored"), 10001, 10001, "live-nfs")):
            self.assertIn("nocopy: true", rendered)
            self.assertIn("external: true", rendered)
            self.assertIn('name: "live-nfs"', rendered)
            self.assertNotIn(config["recordings_dir"], rendered)
        ports["8080/tcp"][0]["HostIp"] = "0.0.0.0"
        with self.assertRaisesRegex(install.InstallError, "bindings"):
            discover()
        ports["8080/tcp"][0]["HostIp"] = "127.0.0.1"
        for change in ({"Name": "replacement"}, {"Type": "bind"}, {"RW": False}):
            mounts[1] = dict(Type="volume", Name="live-nfs", RW=True, Destination="/data/recordings")
            mounts[1].update(change)
            with self.assertRaises(install.InstallError):
                discover()

    def test_development_inbox_is_opt_in_and_read_only(self):
        config = deployment_config()
        self.assertNotIn("IR_DEVELOPMENT_UPDATES", install.render_compose(config))
        with tempfile.TemporaryDirectory() as root:
            public = Path(root) / "public.json"
            inbox = Path(root) / "inbox"
            inbox.mkdir()
            args = install.cli_parser().parse_args(["--dev-update-dir", str(inbox), "--dev-trust-file", str(public)])
            key = {"key_id": "dev-test", "public_key_base64": base64.b64encode(os.urandom(32)).decode()}
            public.write_text(json.dumps([key]))
            config["dev_updates"] = install.dev_update_settings(args, None, True)
            rendered = install.render_compose(config)
            self.assertIn("target: /run/ir-dev-updates\n        read_only: true", rendered)
            self.assertIn(key["public_key_base64"], rendered)
            with self.assertRaises(install.InstallError):
                install.dev_update_settings(args, None, False)
            key["private_key"] = "forbidden"
            public.write_text(json.dumps([key]))
            with self.assertRaises(install.InstallError):
                install.dev_update_settings(args, config, True)


    def test_compose_uses_exact_build_identity_and_separated_persistent_mounts(self):
        config = deployment_config()
        compose = install.render_compose(config)
        self.assertIn('VERSION: "1.2.3"', compose)
        self.assertIn(f'COMMIT: "{COMMIT}"', compose)
        self.assertIn(f'BUILD_TIME: "{BUILD_TIME_GIT}"', compose)
        self.assertIn('RELEASE_CHANNEL: "stable"', compose)
        build_labels = compose.split("      labels:\n", 1)[1].split("    user:", 1)[0]
        for label, value in (
            ("org.opencontainers.image.source", install.REPOSITORY_SOURCE),
            ("org.opencontainers.image.version", "1.2.3"),
            ("org.opencontainers.image.revision", COMMIT),
            ("org.opencontainers.image.created", BUILD_TIME_GIT),
            ("com.integrated-recorder.release-channel", "stable"),
            ("com.integrated-recorder.release-tag", "v1.2.3"),
        ):
            self.assertIn(f'{label}: "{value}"', build_labels)
        self.assertIn('com.integrated-recorder.release-channel: "stable"', compose)
        self.assertIn("source: application-state\n        target: /data", compose)
        self.assertIn("target: /data/recordings", compose)
        self.assertIn('source: "/mnt/archive with spaces/recordings"', compose)
        self.assertIn("create_host_path: false", compose)
        self.assertIn('published: "18080"', compose)
        self.assertIn('host_ip: "127.0.0.1"', compose)
        self.assertIn('COOKIE_SECURE: "0"', compose)
        self.assertNotIn("AUTH_DISABLED", compose)
        self.assertNotIn("auth_disabled: \"1\"", compose)

    def test_rc8_dockerfile_without_labels_gets_verified_labels_from_compose(self):
        dockerfile = (Path(install.__file__).resolve().parent / "testdata" / "Dockerfile.v0.1.0-rc.8").read_text(encoding="utf-8")
        self.assertNotIn("LABEL ", dockerfile)
        for name in ("VERSION", "COMMIT", "BUILD_TIME", "RELEASE_CHANNEL"):
            self.assertIn(f"ARG {name}=", dockerfile)
        config = deployment_config("/srv/recordings", version="0.1.0-rc.8", channel="prerelease")
        compose = install.render_compose(config)
        build_section = compose.split("    build:\n", 1)[1].split("    user:", 1)[0]
        self.assertIn('VERSION: "0.1.0-rc.8"', build_section)
        self.assertIn(f'COMMIT: "{COMMIT}"', build_section)
        self.assertIn(f'BUILD_TIME: "{BUILD_TIME_GIT}"', build_section)
        self.assertIn('RELEASE_CHANNEL: "prerelease"', build_section)
        self.assertIn(f'org.opencontainers.image.source: "{install.REPOSITORY_SOURCE}"', build_section)
        self.assertIn('com.integrated-recorder.release-tag: "v0.1.0-rc.8"', build_section)

    def test_compose_build_labels_follow_future_pinned_release_metadata(self):
        config = deployment_config(version="2.4.0-rc.2", channel="prerelease")
        config["release"].update({"tag": "v2.4.0-rc.2", "commit": "c" * 40, "build_time": "2030-01-02T03:04:05+00:00"})
        build_section = install.render_compose(config).split("    build:\n", 1)[1].split("    user:", 1)[0]
        self.assertIn('VERSION: "2.4.0-rc.2"', build_section)
        self.assertIn(f'COMMIT: "{"c" * 40}"', build_section)
        self.assertIn('BUILD_TIME: "2030-01-02T03:04:05+00:00"', build_section)
        self.assertIn('com.integrated-recorder.release-tag: "v2.4.0-rc.2"', build_section)
        self.assertIn('org.opencontainers.image.source: "https://github.com/integrated-recorder/core"', build_section)

    def test_image_label_verification_rejects_wrong_release_metadata(self):
        expected = deployment_config()["release"]
        expected_labels = {
            "org.opencontainers.image.source": install.REPOSITORY_SOURCE,
            "org.opencontainers.image.version": expected["version"],
            "org.opencontainers.image.revision": expected["commit"],
            "org.opencontainers.image.created": expected["build_time"],
            "com.integrated-recorder.release-channel": expected["channel"],
            "com.integrated-recorder.release-tag": expected["tag"],
        }
        with mock.patch.object(install, "run", return_value=subprocess.CompletedProcess([], 0, json.dumps(expected_labels), "")):
            install.verify_image_labels("image:test", expected)
        for key in expected_labels:
            wrong = dict(expected_labels, **{key: "incorrect"})
            with self.subTest(label=key), mock.patch.object(
                install, "run", return_value=subprocess.CompletedProcess([], 0, json.dumps(wrong), "")
            ):
                with self.assertRaisesRegex(install.InstallError, "labels do not match"):
                    install.verify_image_labels("image:test", expected)

    def test_retry_after_rc8_image_label_failure_preserves_pending_source_and_archives(self):
        with tempfile.TemporaryDirectory(prefix="installer rc8 retry ") as root:
            install_dir = Path(root) / "install"
            archive = Path(root) / "recordings"
            source = install_dir / "source" / COMMIT
            install_dir.mkdir()
            archive.mkdir()
            source.mkdir(parents=True)
            (source / ".git").mkdir()
            (source / "Dockerfile").write_text(
                (Path(install.__file__).resolve().parent / "testdata" / "Dockerfile.v0.1.0-rc.8").read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            source_marker = source / "keep-source.txt"
            source_marker.write_text("cached official RC8 source", encoding="utf-8")
            archive_marker = archive / "keep-recording.bin"
            archive_marker.write_bytes(b"existing recording archive")
            release_data = {
                "tag": "v0.1.0-rc.8",
                "source": install.REPOSITORY_SOURCE,
                "version": "0.1.0-rc.8",
                "commit": COMMIT,
                "build_time": BUILD_TIME_GIT,
                "channel": "prerelease",
                "architecture_manifest": "amd64",
                "manifest_identity_checked": True,
                "manifest_signature_independently_verified": False,
            }
            pending = {
                "schema_version": 1,
                "repository": install.REPOSITORY,
                "release": release_data,
                "recordings_dir": str(archive),
                "port": 18080,
                "architecture": "amd64",
                "compose_project": install.COMPOSE_PROJECT,
                "state_volume": install.STATE_VOLUME,
                "source_dir": str(source),
                "image": f"localhost/integrated-recorder-core:{COMMIT}",
                "network_exposure": "127.0.0.1",
                "container_uid": install.CONTAINER_UID,
                "container_gid": install.CONTAINER_GID,
            }
            pending_path = install_dir / "deployment.pending.json"
            install.write_metadata(pending_path, pending)
            args = install.cli_parser().parse_args([
                "--install-dir", str(install_dir), "--recordings-dir", str(archive),
            ])
            image_labels = {
                "org.opencontainers.image.source": install.REPOSITORY_SOURCE,
                "org.opencontainers.image.version": "0.1.0-rc.8",
                "org.opencontainers.image.revision": COMMIT,
                "org.opencontainers.image.created": BUILD_TIME_GIT,
                "com.integrated-recorder.release-channel": "prerelease",
                "com.integrated-recorder.release-tag": "v0.1.0-rc.8",
            }
            failure_labels = dict(image_labels, **{"org.opencontainers.image.revision": "wrong-commit"})
            inspect_attempts = 0

            def fake_run(argv, **kwargs):
                nonlocal inspect_attempts
                identity = docker_identity_result(argv)
                if identity:
                    return identity
                if argv[1:3] == ["image", "inspect"]:
                    inspect_attempts += 1
                    labels = failure_labels if inspect_attempts == 1 else image_labels
                    return subprocess.CompletedProcess(argv, 0, json.dumps(labels), "")
                return subprocess.CompletedProcess(argv, 0, "", "")

            common_patches = (
                mock.patch.object(install, "docker_preflight", return_value="amd64"),
                mock.patch.object(install, "verify_existing_state_volume"),
                mock.patch.object(install, "prepare_source", return_value=(source, BUILD_TIME_GIT)),
                mock.patch.object(install, "verify_image_binaries"),
                mock.patch.object(install, "probe_archive_permissions"),
                mock.patch.object(install, "wait_for_runtime", return_value={
                    "state": "uninitialized", "administrator_configured": False, "auth_disabled": False,
                    "version": "0.1.0-rc.8", "release_channel": "prerelease",
                }),
                mock.patch.object(install, "run", side_effect=fake_run),
                mock.patch.object(install, "network_settings", return_value=("127.0.0.1", 8443)),
            )
            with common_patches[0], common_patches[1], common_patches[2], common_patches[3], common_patches[4], common_patches[5], common_patches[6], common_patches[7]:
                with self.assertRaisesRegex(install.InstallError, "image labels do not match"):
                    install.install(args)
                pending_after_failure = install.read_pending(pending_path)
                self.assertEqual(pending_after_failure["release"], release_data)
                self.assertEqual(pending_after_failure["recordings_dir"], str(archive.resolve()))
                self.assertFalse(pending_after_failure.get("compose_started", False))
                self.assertTrue((install_dir / "compose.pending.yaml").is_file())
                self.assertEqual(source_marker.read_text(encoding="utf-8"), "cached official RC8 source")
                self.assertEqual(archive_marker.read_bytes(), b"existing recording archive")

                install.install(args)

            self.assertEqual(inspect_attempts, 2)
            self.assertIsNone(install.read_pending(pending_path))
            current = install.load_metadata(install_dir / "deployment.json")
            self.assertEqual(current["release"]["tag"], "v0.1.0-rc.8")
            self.assertEqual(current["release"]["commit"], COMMIT)
            self.assertEqual(current["recordings_dir"], str(archive.resolve()))
            self.assertEqual(source_marker.read_text(encoding="utf-8"), "cached official RC8 source")
            self.assertEqual(archive_marker.read_bytes(), b"existing recording archive")

    def test_retry_after_non_loopback_readiness_failure_preserves_pending_install_and_data(self):
        with tempfile.TemporaryDirectory(prefix="installer nonloopback retry ") as root:
            install_dir = Path(root) / "install dir"
            archive = Path(root) / "recordings with spaces"
            source = install_dir / "source" / COMMIT
            install_dir.mkdir()
            archive.mkdir()
            source.mkdir(parents=True)
            (source / ".git").mkdir()
            source_marker = source / "cached-source.txt"
            source_marker.write_text("exact pinned release source", encoding="utf-8")
            archive_marker = archive / "keep-recording.bin"
            archive_marker.write_bytes(b"recording bytes survive retry")
            release_data = {
                "tag": "v0.1.0-rc.8",
                "source": install.REPOSITORY_SOURCE,
                "version": "0.1.0-rc.8",
                "commit": COMMIT,
                "build_time": BUILD_TIME_GIT,
                "channel": "prerelease",
                "architecture_manifest": "amd64",
                "manifest_identity_checked": True,
                "manifest_signature_independently_verified": False,
            }
            pending = {
                "schema_version": 1,
                "repository": install.REPOSITORY,
                "release": release_data,
                "recordings_dir": str(archive),
                "port": 18080,
                "bind": "100.78.57.60",
                "network_exposure": "100.78.57.60",
                "https_port": 18443,
                "architecture": "amd64",
                "compose_project": install.COMPOSE_PROJECT,
                "state_volume": install.STATE_VOLUME,
                "source_dir": str(source),
                "image": f"localhost/integrated-recorder-core:{COMMIT}",
                "container_uid": install.CONTAINER_UID,
                "container_gid": install.CONTAINER_GID,
                "compose_started": True,
            }
            pending_path = install_dir / "deployment.pending.json"
            install.write_metadata(pending_path, pending)
            args = install.cli_parser().parse_args([
                "--install-dir", str(install_dir), "--recordings-dir", str(archive),
            ])
            ready_status = {
                "state": "uninitialized",
                "administrator_configured": False,
                "auth_disabled": False,
                "version": "0.1.0-rc.8",
                "release_channel": "prerelease",
            }
            readiness = mock.Mock(side_effect=[
                install.InstallError("Runtime Host did not become healthy on bind address 100.78.57.60."),
                ready_status,
            ])
            state_volume = mock.patch.object(install, "verify_existing_state_volume")
            with state_volume as verify_volume, \
                 mock.patch.object(install, "docker_preflight", return_value="amd64"), \
                 mock.patch.object(install, "prepare_source", return_value=(source, BUILD_TIME_GIT)), \
                 mock.patch.object(install, "verify_image_labels"), \
                 mock.patch.object(install, "verify_image_binaries"), \
                 mock.patch.object(install, "probe_archive_permissions"), \
                 mock.patch.object(install, "candidate_generation_state", return_value="uncommitted"), \
                 mock.patch.object(install, "wait_for_runtime", readiness) as wait_runtime, \
                 mock.patch.object(install, "bind_port_available", return_value=True), \
                 mock.patch.object(install, "run", side_effect=identity_run):
                with self.assertRaisesRegex(install.InstallError, "100.78.57.60"):
                    install.install(args)

                pending_after_failure = install.read_pending(pending_path)
                self.assertTrue(pending_after_failure["compose_started"])
                self.assertEqual(pending_after_failure["release"], release_data)
                self.assertEqual(pending_after_failure["recordings_dir"], str(archive.resolve()))
                self.assertEqual(pending_after_failure["bind"], "100.78.57.60")
                self.assertTrue((install_dir / "compose.pending.yaml").is_file())
                self.assertEqual(source_marker.read_text(encoding="utf-8"), "exact pinned release source")
                self.assertEqual(archive_marker.read_bytes(), b"recording bytes survive retry")

                # A failed preflight on a retry must not forget that Compose
                # already started and may have persisted credentials or keys.
                with mock.patch.object(install, "verify_image_labels", side_effect=install.InstallError("label mismatch")):
                    with self.assertRaisesRegex(install.InstallError, "label mismatch"):
                        install.install(args)
                self.assertIs(install.read_pending(pending_path).get("compose_started"), True)
                verify_volume.side_effect = install.InstallError("state volume missing")
                with mock.patch.object(install, "run") as docker:
                    with self.assertRaisesRegex(install.InstallError, "state volume missing"):
                        install.install(args)
                    docker.assert_not_called()
                verify_volume.assert_called_with(True)
                verify_volume.side_effect = None

                install.install(args)

            verify_volume.assert_called_with(True)
            wait_runtime.assert_has_calls([
                mock.call(18080, mock.ANY, bind="100.78.57.60",
                          timeout=install.COMPOSE_WAIT_SECONDS,
                          compose_file=install_dir.resolve() / "compose.pending.yaml", https_port=18443),
                mock.call(18080, mock.ANY, bind="100.78.57.60",
                          timeout=install.COMPOSE_WAIT_SECONDS,
                          compose_file=install_dir.resolve() / "compose.pending.yaml", https_port=18443),
            ])
            self.assertIsNone(install.read_pending(pending_path))
            current = install.load_metadata(install_dir / "deployment.json")
            self.assertEqual(current["release"], release_data)
            self.assertEqual(current["recordings_dir"], str(archive.resolve()))
            self.assertEqual(current["bind"], "100.78.57.60")
            self.assertTrue(current["owner_setup_required"])
            self.assertEqual(source_marker.read_text(encoding="utf-8"), "exact pinned release source")
            self.assertEqual(archive_marker.read_bytes(), b"recording bytes survive retry")

    def test_compose_escapes_compose_interpolation_for_dollar_in_paths(self):
        compose = install.render_compose(deployment_config("/mnt/archive/$recordings"))
        self.assertIn("/mnt/archive/$$recordings", compose)

    def test_existing_data_volume_is_stable_and_no_global_cleanup_is_used(self):
        compose = install.render_compose(deployment_config())
        self.assertIn(f"name: {install.STATE_VOLUME}", compose)
        source = Path(install.__file__).read_text(encoding="utf-8")
        for forbidden in (
            "docker compose down -v", "docker system prune", "docker volume prune",
            "docker network prune", "docker volume rm", "docker rm --force $(docker ps",
        ):
            self.assertNotIn(forbidden, source)

    def test_existing_compose_project_is_detected_before_installation(self):
        with mock.patch.object(install, "run", side_effect=[
            subprocess.CompletedProcess([], 0, "abc123def456\n", ""),
        ]) as command:
            message = install.docker_existing_installation()
        self.assertIn("Compose project integrated-recorder", message)
        self.assertEqual(command.call_count, 1)

        with mock.patch.object(install, "run", side_effect=[
            subprocess.CompletedProcess([], 0, "", ""),
            subprocess.CompletedProcess([], 0, "", ""),
            subprocess.CompletedProcess([], 0, "", ""),
            subprocess.CompletedProcess([], 0, "integrated-recorder_default\n", ""),
        ]):
            message = install.docker_existing_installation()
        self.assertIn("existing Compose network integrated-recorder_default", message)

    def test_existing_install_never_silently_creates_a_replacement_state_volume(self):
        with mock.patch.object(install, "run", return_value=subprocess.CompletedProcess([], 1, "", "missing")) as command:
            with self.assertRaisesRegex(install.InstallError, "refusing to create an empty replacement"):
                install.verify_existing_state_volume(True)
        self.assertEqual(command.call_count, 1)
        with mock.patch.object(install, "run", return_value=subprocess.CompletedProcess([], 1, "", "missing")) as command:
            install.verify_existing_state_volume(False)
        command.assert_not_called()

    def test_nonempty_unmarked_install_directory_is_preserved_and_rejected(self):
        with tempfile.TemporaryDirectory() as root:
            install_dir = Path(root) / "existing deployment"
            install_dir.mkdir()
            sentinel = install_dir / "user-data.txt"
            sentinel.write_text("keep", encoding="utf-8")
            with self.assertRaises(install.InstallError):
                install.ensure_install_dir(install_dir, has_marker=False)
            self.assertEqual(sentinel.read_text(encoding="utf-8"), "keep")

    def test_deployment_metadata_round_trip_is_idempotent(self):
        with tempfile.TemporaryDirectory() as root:
            metadata_path = Path(root) / "deployment.json"
            metadata = {
                "schema_version": 1,
                "release": deployment_config()["release"],
                "recordings_dir": "/mnt/archive with spaces/recordings",
                "port": 18080,
            }
            install.write_metadata(metadata_path, metadata)
            original = metadata_path.read_bytes()
            self.assertEqual(install.load_metadata(metadata_path), metadata)
            install.write_metadata(metadata_path, install.load_metadata(metadata_path))
            self.assertEqual(metadata_path.read_bytes(), original)

    def test_runtime_startup_acceptance_requires_health_setup_and_html(self):
        health = mock.MagicMock()
        health.__enter__.return_value = health
        health.read.return_value = b'{"status":"ok"}'
        with mock.patch.object(install.urllib.request, "build_opener") as opener_factory, \
             mock.patch.object(install, "get_setup_status") as setup_status, \
             mock.patch.object(install, "verify_browser_ui") as verify_ui:
            opener_factory.return_value.open.return_value = health
            status = {
                "state": "uninitialized",
                "administrator_configured": False,
                "auth_disabled": False,
                "version": "1.2.3",
                "release_channel": "stable",
            }
            setup_status.return_value = status
            bind = "100.78.57.60"
            self.assertEqual(install.wait_for_runtime(18080, deployment_config()["release"], timeout=1, bind=bind), status)
            opener_factory.return_value.open.assert_called_once_with(
                "http://100.78.57.60:18080/healthz", timeout=3
            )
            setup_status.assert_called_once_with(18080, bind)
            verify_ui.assert_called_once_with(18080, bind)

    def test_runtime_redirect_does_not_dial_unverified_destinations(self):
        for url in ("http://127.0.0.1:8443/api/setup/status", "https://127.0.0.1:7777/api/setup/status",
                    "https://user@127.0.0.1:8443/api/setup/status", "https://[::1]:8443/other",
                    "https://localhost:8443/api/setup/status?redirect=1", "https://[invalid"):
            with self.subTest(url=url), mock.patch.object(install, "run") as run, self.assertRaises(install.InstallError):
                install._check_redirected_runtime(url, "127.0.0.1", 8443, Path("compose"))
            run.assert_not_called()
        with mock.patch.object(install, "run", return_value=subprocess.CompletedProcess([], 1)) as run, \
                mock.patch.object(install.socket, "create_connection") as dial, self.assertRaises(install.InstallError):
            install._check_redirected_runtime("https://other.test:8443/api/setup/status", "::", 8443, Path("compose"))
        self.assertEqual(run.call_args.args[0][-2:], ["https-probe-trust", "other.test"])
        dial.assert_not_called()

    def test_legacy_https_redirect_keeps_system_trust_and_dials_only_bound_address(self):
        old = subprocess.CompletedProcess([], 2, "", "runtime-host: supported command: reset-password <login>\n")
        with mock.patch.object(install, "run", return_value=old), \
                mock.patch.object(install.ssl, "create_default_context") as pki, \
                mock.patch.object(install.socket, "create_connection", side_effect=OSError) as dial, \
                self.assertRaises(install.InstallError):
            install._check_redirected_runtime("https://recorder.test:8443/api/setup/status", "::", 8443, Path("compose"))
        pki.assert_called_once_with()
        dial.assert_called_once_with(("::1", 8443), timeout=5)

    def test_probe_addresses_follow_ipv4_ipv6_and_wildcard_bind_semantics(self):
        for bind, expected in (
            ("127.0.0.1", "127.0.0.1"),
            ("100.78.57.60", "100.78.57.60"),
            ("0.0.0.0", "127.0.0.1"),
            ("::1", "::1"),
            ("2001:db8::20", "2001:db8::20"),
            ("::", "::1"),
        ):
            self.assertEqual(install.runtime_probe_host(bind), expected, bind)
        self.assertEqual(
            install.runtime_probe_url("2001:db8::20", 18080, "/healthz"),
            "http://[2001:db8::20]:18080/healthz",
        )

    def test_setup_status_and_setup_html_probes_use_the_selected_bind(self):
        setup_response = mock.MagicMock()
        setup_response.read.return_value = b'{"state":"uninitialized"}'
        setup_response.__enter__.return_value = setup_response
        with mock.patch.object(install.urllib.request, "build_opener") as opener_factory:
            opener = opener_factory.return_value
            opener.open.return_value = setup_response
            self.assertEqual(install.get_setup_status(18080, "100.78.57.60"), {"state": "uninitialized"})
            opener.open.assert_called_once_with("http://100.78.57.60:18080/api/setup/status", timeout=5)

        page_response = mock.MagicMock()
        page_response.status = 200
        page_response.headers = {"Content-Type": "text/html; charset=utf-8"}
        page_response.read.return_value = b'<html><div id="root"></div></html>'
        page_response.__enter__.return_value = page_response
        with mock.patch.object(install.urllib.request, "build_opener") as opener_factory:
            opener = opener_factory.return_value
            opener.open.return_value = page_response
            install.verify_browser_ui(18080, "100.78.57.60")
            request = opener.open.call_args.args[0]
            self.assertEqual(request.full_url, "http://100.78.57.60:18080/setup")
            self.assertIn("text/html", request.get_header("Accept"))

    def test_ipv6_bind_uses_bracketed_url_and_ipv6_socket_for_port_selection(self):
        fake_socket = mock.MagicMock()
        fake_socket.__enter__.return_value = fake_socket
        fake_socket.getsockname.return_value = ("::1", 49152, 0, 0)
        with mock.patch.object(install, "bind_port_available", side_effect=[False, True]) as available, \
             mock.patch.object(install.socket, "socket", return_value=fake_socket) as socket_factory:
            self.assertEqual(install.choose_port(None, bind="::"), 49152)
        self.assertEqual(available.call_args_list[0].args, ("::", 8080))
        socket_factory.assert_called_once_with(install.socket.AF_INET6, install.socket.SOCK_STREAM)
        fake_socket.bind.assert_called_once_with(("::", 0, 0, 0))

    def test_first_run_status_requires_enabled_auth_and_known_build_identity(self):
        status = {
            "state": "uninitialized",
            "administrator_configured": False,
            "auth_disabled": False,
            "version": "1.2.3",
            "release_channel": "stable",
        }
        install.validate_setup_status(status, deployment_config()["release"])
        invalid = dict(status, auth_disabled=True)
        with self.assertRaises(install.InstallError):
            install.validate_setup_status(invalid, deployment_config()["release"])
        invalid = dict(status, version="dev")
        with self.assertRaises(install.InstallError):
            install.validate_setup_status(invalid, deployment_config()["release"])

    def test_browser_setup_route_is_verified_as_html_not_only_as_health_json(self):
        response = mock.MagicMock()
        response.status = 200
        response.headers = {"Content-Type": "text/html; charset=utf-8"}
        response.read.return_value = b"<html><div id=\"root\"></div></html>"
        response.__enter__.return_value = response
        for bind, url_host in (("127.0.0.1", "127.0.0.1"), ("::1", "[::1]"), ("0.0.0.0", "127.0.0.1"), ("::", "[::1]")):
            with self.subTest(bind=bind), mock.patch.object(
                install.urllib.request, "build_opener", return_value=mock.Mock(open=mock.Mock(return_value=response))
            ) as opener_factory:
                install.verify_browser_ui(8080, bind)
                request = opener_factory.return_value.open.call_args.args[0]
                self.assertEqual(request.full_url, f"http://{url_host}:8080/setup")
                self.assertEqual(request.get_header("Accept"), "text/html")
        response.read.assert_called_with(256 * 1024)

    def test_actual_compiled_identity_check_requires_each_application_identity_field(self):
        with tempfile.TemporaryDirectory() as root:
            binary = Path(root) / "runtime-host"
            release_info = deployment_config()["release"]
            binary.write_bytes("|".join(release_info.values()).encode())
            self.assertEqual(install.binary_embeds_identity(binary, release_info), [])
            binary.write_bytes(b"dev|unknown|development")
            self.assertEqual(
                set(install.binary_embeds_identity(binary, release_info)),
                {release_info["version"], release_info["commit"], release_info["build_time"], release_info["channel"]},
            )

    def test_image_identity_probe_checks_host_and_control_plane_binaries(self):
        release_info = deployment_config()["release"]
        seen = []

        def fake_run(argv, **kwargs):
            seen.append(argv)
            if argv[1:2] == ["create"]:
                return subprocess.CompletedProcess(argv, 0, "container-id\n", "")
            if argv[1:3] == ["cp", "container-id:/tmp/ir-build-identity/runtime-host"]:
                Path(argv[-1]).write_bytes("|".join(release_info.values()).encode())
            elif argv[1:3] == ["cp", "container-id:/tmp/ir-build-identity/control-plane"]:
                Path(argv[-1]).write_bytes("|".join(release_info.values()).encode())
            elif argv[1:2] == ["cp"]:
                Path(argv[-1]).write_bytes(b"present")
            return subprocess.CompletedProcess(argv, 0, "", "")

        with mock.patch.object(install, "run", side_effect=fake_run):
            install.verify_image_binaries("image:test", release_info)
        self.assertIn(["docker", "start", "--attach", "container-id"], seen)
        self.assertIn(["docker", "rm", "--force", "container-id"], seen)

        def invalid_host(argv, **kwargs):
            result = fake_run(argv, **kwargs)
            if argv[1:3] == ["cp", "container-id:/tmp/ir-build-identity/runtime-host"]:
                Path(argv[-1]).write_bytes(b"development")
            return result

        with mock.patch.object(install, "run", side_effect=invalid_host):
            with self.assertRaisesRegex(install.InstallError, "runtime-host binary does not contain"):
                install.verify_image_binaries("image:test", release_info)

    def test_host_port_selection_avoids_conflict_and_preserves_an_existing_port(self):
        self.assertEqual(install.choose_port(None, existing=19080, available=lambda _: False), 19080)
        with self.assertRaises(install.InstallError):
            install.choose_port(8080, available=lambda _: False)
        with mock.patch.object(install, "bind_port_available", side_effect=lambda bind, port: port != 8080) as available:
            fake_socket = mock.MagicMock()
            fake_socket.__enter__.return_value = fake_socket
            fake_socket.getsockname.return_value = ("127.0.0.1", 49152)
            with mock.patch.object(install.socket, "socket", return_value=fake_socket):
                self.assertEqual(install.choose_port(None), 49152)
        available.assert_called_once_with("127.0.0.1", 8080)

    def test_host_port_conflict_probe_uses_selected_interface(self):
        with mock.patch.object(install, "bind_port_available", return_value=False) as available:
            with self.assertRaisesRegex(install.InstallError, "unavailable"):
                install.choose_port(18080, bind="100.78.57.60")
        available.assert_called_once_with("100.78.57.60", 18080)

    def test_default_and_https_port_conflicts_are_checked_on_selected_bind(self):
        with mock.patch.object(install, "bind_port_available", side_effect=[False, True]) as available:
            fake_socket = mock.MagicMock()
            fake_socket.__enter__.return_value = fake_socket
            fake_socket.getsockname.return_value = ("100.78.57.60", 49152)
            with mock.patch.object(install.socket, "socket", return_value=fake_socket):
                self.assertEqual(install.choose_port(None, bind="100.78.57.60"), 49152)
        self.assertEqual(
            available.call_args_list,
            [mock.call("100.78.57.60", 8080)],
        )

        args = install.cli_parser().parse_args([
            "--recordings-dir", "/tmp/records", "--bind", "100.78.57.60", "--https-port", "18443"
        ])
        with mock.patch.object(install, "bind_port_available", return_value=False) as https_available:
            with self.assertRaisesRegex(install.InstallError, "18443 is unavailable"):
                install.network_settings(args, None, Path("/tmp"))
        https_available.assert_called_once_with("100.78.57.60", 18443)

    def test_docker_preflight_requires_local_linux_engine_on_supported_architecture(self):
        install.docker_architecture("linux/aarch64")
        self.assertEqual(install.docker_architecture("linux/x86_64"), "amd64")
        with self.assertRaisesRegex(install.InstallError, "Linux engine"):
            install.docker_architecture("darwin/arm64")
        with self.assertRaisesRegex(install.InstallError, "unsupported"):
            install.docker_architecture("linux/ppc64le")

        with mock.patch.object(install, "check_compose_version"), mock.patch.object(
            install, "run", side_effect=[
                subprocess.CompletedProcess([], 0, '[{"Endpoints":{"docker":{"Host":"ssh://remote"}}}]', ""),
            ]
        ):
            with self.assertRaisesRegex(install.InstallError, "remote"):
                install.docker_preflight()

    def test_permission_failure_is_actionable_and_does_not_chown_nonempty_archive(self):
        with tempfile.TemporaryDirectory(prefix="archive permissions ") as temp_dir:
            directory = Path(temp_dir) / "existing recordings"
            directory.mkdir(mode=0o751)
            original = directory / "keep.bin"
            original.write_bytes(b"existing archive data")
            directory.chmod(0o751)
            before = directory.stat()
            contents_before = original.read_bytes()

            message = install.permission_failure_message(directory)
            self.assertIn("10001:10001", message)
            self.assertIn("NFS with root-squash", message)
            self.assertIn(str(directory), message)
            with mock.patch.object(
                install,
                "run",
                return_value=subprocess.CompletedProcess([], 1, "", "permission denied"),
            ) as command:
                with self.assertRaises(install.InstallError):
                    install.probe_archive_permissions("image:test", directory, created=False)

            self.assertEqual(command.call_count, 1)
            invocation = command.call_args.args[0]
            self.assertIn("docker", invocation[0])
            probe_command = invocation[-1]
            self.assertNotIn("chmod", probe_command)
            self.assertNotIn("chown", probe_command)
            after = directory.stat()
            self.assertEqual((after.st_uid, after.st_gid, after.st_mode), (before.st_uid, before.st_gid, before.st_mode))
            self.assertEqual(original.read_bytes(), contents_before)
            self.assertEqual(sorted(path.name for path in directory.iterdir()), ["keep.bin"])

    def test_existing_empty_directory_is_not_chowned_or_chmodded(self):
        with tempfile.TemporaryDirectory(prefix="empty archive permissions ") as temp_dir:
            directory = Path(temp_dir) / "empty recordings"
            directory.mkdir(mode=0o751)
            directory.chmod(0o751)
            before = directory.stat()

            with mock.patch.object(
                install,
                "run",
                return_value=subprocess.CompletedProcess([], 1, "", "permission denied"),
            ) as command:
                with self.assertRaises(install.InstallError):
                    install.probe_archive_permissions("image:test", directory, created=False)

            self.assertEqual(command.call_count, 1)
            probe_command = command.call_args.args[0][-1]
            self.assertNotIn("chmod", probe_command)
            self.assertNotIn("chown", probe_command)
            after = directory.stat()
            self.assertEqual((after.st_uid, after.st_gid, after.st_mode), (before.st_uid, before.st_gid, before.st_mode))
            self.assertEqual(list(directory.iterdir()), [])

    def test_new_empty_directory_can_only_receive_nonrecursive_directory_chown(self):
        directory = Path("/mnt/media/new folder, comma")
        seen_compose = []

        def fake_run(argv, **kwargs):
            compose_path = Path(argv[argv.index("--file") + 1])
            seen_compose.append(compose_path.read_text(encoding="utf-8"))
            if len(seen_compose) == 1:
                return subprocess.CompletedProcess(argv, 1, "", "permission denied")
            if "chown 10001:10001 /recordings" in argv[-1]:
                return subprocess.CompletedProcess(argv, 0, "", "")
            return subprocess.CompletedProcess(argv, 0, "", "")

        with mock.patch.object(install, "run", side_effect=fake_run) as command:
            install.probe_archive_permissions("image:test", directory, created=True)
        self.assertEqual(command.call_count, 3)
        self.assertIn('source: "/mnt/media/new folder, comma"', seen_compose[0])
        self.assertIn("network_mode: none", seen_compose[0])
        self.assertNotIn("-R", " ".join(command.call_args_list[1].args[0]))

    def test_startup_verifies_tag_sha_outside_branch_and_releases_without_auto_upgrade(self):
        source = Path(install.__file__).read_text(encoding="utf-8")
        self.assertIn('"fetch", "--depth=1", "origin", refspec', source)
        self.assertIn('git_output(temp, "rev-parse", f"{release[\'tag\']}^{{commit}}")', source)
        self.assertIn("if policy in (\"preserve-current\", \"resume-pending\")", source)
        self.assertIn("Pass --upgrade to change its application release", source)


class IsolatedDockerInstallAcceptanceTests(unittest.TestCase):
    """Opt-in real Docker acceptance. Set IR_RUN_INSTALL_DOCKER_E2E=1 to run.

    The test owns a unique Compose project, named state volume, install dir and
    archive directory. Cleanup is explicitly scoped to those resources and
    never uses global Docker cleanup commands.
    """

    @unittest.skipUnless(
        os.environ.get("IR_RUN_INSTALL_DOCKER_E2E") == "1",
        "set IR_RUN_INSTALL_DOCKER_E2E=1 to run the isolated real Docker install acceptance",
    )
    def test_fresh_install_on_selected_host_interface_and_retry_is_idempotent(self):
        if shutil.which("docker") is None:
            self.fail("Docker integration was requested, but the Docker CLI is unavailable.")
        architecture = install.docker_preflight()
        bind = os.environ.get("IR_INSTALL_DOCKER_TEST_BIND") or install.discover_host_address()
        bind = install.normalize_bind(bind)
        address = ipaddress.ip_address(bind)
        if address.is_loopback or address.is_unspecified:
            self.fail("Set IR_INSTALL_DOCKER_TEST_BIND to a non-loopback address assigned to this Docker host.")
        if not install.bind_port_available(bind, 0):
            self.skipTest(f"Docker host address {bind} is not assigned locally.")

        project = f"ir-installer-e2e-{uuid.uuid4().hex[:12]}"
        volume = f"{project}-state"
        version = os.environ.get("IR_INSTALL_DOCKER_TEST_VERSION")
        with tempfile.TemporaryDirectory(prefix="integrated recorder docker install ") as root:
            root_path = Path(root)
            install_dir = root_path / "deployment with spaces"
            archive = root_path / "recordings with spaces"
            archive.mkdir()
            archive_marker = archive / "host-archive-marker.bin"
            archive_marker.write_bytes(b"preserved through container recreation")
            argv = ["--install-dir", str(install_dir), "--recordings-dir", str(archive), "--bind", bind]
            if version:
                argv.extend(["--version", version])
            args = install.cli_parser().parse_args(argv)
            compose_file = install_dir / "compose.yaml"
            pending_compose = install_dir / "compose.pending.yaml"
            state_marker = ".installer-acceptance-state-marker"

            def container_id() -> str:
                result = install.run(install.compose_command(compose_file, "ps", "-q", "archiver"))
                value = result.stdout.strip()
                self.assertTrue(value, "isolated installer Compose project has no archiver container")
                return value

            def assert_data_mounts(container: str, metadata: dict) -> None:
                inspect = json.loads(install.run(["docker", "inspect", container]).stdout)[0]
                mounts = {entry.get("Destination"): entry for entry in inspect.get("Mounts", [])}
                self.assertEqual(mounts["/data"].get("Type"), "volume")
                self.assertEqual(mounts["/data"].get("Name"), volume)
                self.assertEqual(mounts["/data/recordings"].get("Type"), "bind")
                self.assertEqual(Path(mounts["/data/recordings"].get("Source", "")).resolve(), archive.resolve())
                self.assertEqual(metadata["bind"], bind)
                self.assertEqual(metadata["architecture"], architecture)
                published = inspect.get("NetworkSettings", {}).get("Ports", {})
                for target, host_port in (
                    (f"{install.CONTAINER_HTTP_PORT}/tcp", str(metadata["port"])),
                    (f"{install.CONTAINER_HTTPS_PORT}/tcp", str(metadata["https_port"])),
                ):
                    bindings = published.get(target) or []
                    self.assertIn(
                        {"HostIp": bind, "HostPort": host_port},
                        bindings,
                        f"{target} is not published on the selected host address",
                    )

            with mock.patch.object(install, "COMPOSE_PROJECT", project), \
                 mock.patch.object(install, "STATE_VOLUME", volume):
                try:
                    self.assertIsNone(install.docker_existing_installation())
                    install.install(args)
                    metadata = install.load_metadata(install_dir / "deployment.json")
                    self.assertFalse((install_dir / "deployment.pending.json").exists())
                    self.assertTrue(metadata["owner_setup_required"])
                    self.assertEqual(metadata["setup_state"], "uninitialized")
                    current_container = container_id()
                    assert_data_mounts(current_container, metadata)
                    archive_marker.write_bytes(b"still present after the first install")

                    install.run([
                        "docker", "exec", "--user", f"{install.CONTAINER_UID}:{install.CONTAINER_GID}",
                        current_container, "/bin/sh", "-ec", f"printf state-preserved > /data/{state_marker}",
                    ])
                    install.run(install.compose_command(
                        compose_file, "up", "-d", "--no-build", "--force-recreate", "--wait",
                        "--wait-timeout", "180", "archiver",
                    ))
                    current_container = container_id()
                    assert_data_mounts(current_container, metadata)
                    state_read = install.run([
                        "docker", "exec", "--user", f"{install.CONTAINER_UID}:{install.CONTAINER_GID}",
                        current_container, "/bin/sh", "-ec", f"test \"$(cat /data/{state_marker})\" = state-preserved",
                    ])
                    self.assertEqual(state_read.returncode, 0)
                    self.assertEqual(archive_marker.read_bytes(), b"still present after the first install")

                    # A second ordinary invocation is idempotent and exercises
                    # the pinned-existing-release path rather than selecting a
                    # newly published release.
                    install.install(args)
                    metadata_after_retry = install.load_metadata(install_dir / "deployment.json")
                    self.assertEqual(metadata_after_retry["release"], metadata["release"])
                    self.assertEqual(archive_marker.read_bytes(), b"still present after the first install")
                    current_container = container_id()
                    assert_data_mounts(current_container, metadata_after_retry)
                    self.assertEqual(install.run([
                        "docker", "exec", "--user", f"{install.CONTAINER_UID}:{install.CONTAINER_GID}",
                        current_container, "/bin/sh", "-ec", f"test \"$(cat /data/{state_marker})\" = state-preserved",
                    ]).returncode, 0)
                finally:
                    cleanup_compose = compose_file if compose_file.exists() else pending_compose
                    if cleanup_compose.exists():
                        install.run(install.compose_command(cleanup_compose, "down", "--remove-orphans"), check=False)
                    volume_probe = install.run(
                        ["docker", "volume", "inspect", "--format={{.Name}}", volume], check=False
                    )
                    if volume_probe.returncode == 0 and volume_probe.stdout.strip() == volume:
                        install.run(["docker", "volume", "rm", volume])


if __name__ == "__main__":
    unittest.main()
