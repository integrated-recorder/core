import base64
import io
import os
import pathlib
import subprocess
import tempfile
import unittest
from unittest import mock

SCRIPT = pathlib.Path(__file__).with_name("pack-dev-update.sh")
source = SCRIPT.read_text().split("<<'PYTHON'\n", 1)[1].rsplit("\nPYTHON", 1)[0]
namespace = {}
exec(compile(source.split("\ntry:\n    main()", 1)[0], str(SCRIPT), "exec"), namespace)


class DevPackTests(unittest.TestCase):
    def test_key_permissions_and_symlinks(self):
        with tempfile.TemporaryDirectory() as root:
            key = pathlib.Path(root) / "key"
            key.write_bytes(base64.b64encode(bytes(64)))
            key.chmod(0o600)
            self.assertEqual(namespace["read_key"](key), base64.b64encode(bytes(64)).decode())
            key.chmod(0o644)
            with self.assertRaises(ValueError):
                namespace["read_key"](key)
            key.chmod(0o600)
            alias = key.with_name("alias")
            alias.symlink_to(key)
            with self.assertRaises(OSError):
                namespace["read_key"](alias)
            key.write_text("invalid")
            with self.assertRaises(ValueError):
                namespace["read_key"](key)

    def test_publish_does_not_replace_even_empty_directory(self):
        with tempfile.TemporaryDirectory() as root:
            source = pathlib.Path(root) / "source"
            target = pathlib.Path(root) / "target"
            source.mkdir()
            target.mkdir()
            with self.assertRaises(ValueError):
                namespace["publish_no_replace"](source, target)
            self.assertTrue(source.is_dir())
            target.rmdir()
            namespace["publish_no_replace"](source, target)
            self.assertTrue(target.is_dir())

    def test_publish_across_parents_exposes_only_completed_directory(self):
        with tempfile.TemporaryDirectory() as root:
            inbox = pathlib.Path(root)
            package = inbox / ".stage" / "package"
            package.mkdir(parents=True)
            package.chmod(0o555)
            target = inbox / ("a" * 40)
            namespace["publish_package"](package, target)
            self.assertEqual(target.stat().st_mode & 0o777, 0o555)
            self.assertFalse(package.exists())

    def test_ci_requires_exact_official_success(self):
        import json
        sha = "a" * 40
        run = {"head_sha": sha, "head_branch": namespace["BRANCH"], "event": "push",
               "conclusion": "success", "status": "completed",
               "repository": {"full_name": namespace["REPOSITORY"]},
               "head_repository": {"full_name": namespace["REPOSITORY"]}}
        def response(record):
            return io.BytesIO(json.dumps({"workflow_runs": [record]}).encode())
        with mock.patch("urllib.request.urlopen", return_value=response(run)):
            namespace["verify_ci"](sha)
        for field, value in (("head_sha", "b" * 40), ("head_branch", "main"),
                             ("event", "pull_request"), ("conclusion", "failure"),
                             ("head_repository", {"full_name": "someone/core"})):
            with self.subTest(field=field), mock.patch("urllib.request.urlopen", return_value=response(dict(run, **{field: value}))):
                with self.assertRaises(ValueError):
                    namespace["verify_ci"](sha)

    def test_rejects_non_full_sha_before_network(self):
        result = subprocess.run([str(SCRIPT), "--sha", "abc", "--inbox", "/tmp",
                                 "--key-file", "/tmp/key", "--key-id", "dev-test"],
                                capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("full lowercase Git commit", result.stderr)


if __name__ == "__main__":
    unittest.main()
