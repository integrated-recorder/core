#!/usr/bin/env bash
set -euo pipefail
# Keep signing material out of shell variables, command arguments, and Docker.
cd "$(dirname "$0")/.."
exec python3 - "$@" <<'PYTHON'
import argparse
import base64
import ctypes
import datetime
import json
import os
import pathlib
import platform
import re
import stat
import subprocess
import sys
import tempfile
import urllib.parse
import urllib.request
import uuid

REPOSITORY = "integrated-recorder/core"
BRANCH = "feat/v0.2-m0-foundation"
ROLES = {
    "runtime-host": "/usr/local/bin/runtime-host",
    "control-plane": "/opt/integrated-recorder/initial/control-plane",
    "recorder-engine": "/opt/integrated-recorder/initial/recorder-engine",
    "adapter-runtime": "/adapters/integrated-recorder-adapter-hls",
}


def verify_ci(sha):
    query = urllib.parse.urlencode({"branch": BRANCH, "head_sha": sha, "event": "push", "status": "success", "per_page": 100})
    url = f"https://api.github.com/repos/{REPOSITORY}/actions/workflows/ci.yml/runs?{query}"
    request = urllib.request.Request(url, headers={"Accept": "application/vnd.github+json", "User-Agent": "integrated-recorder-dev-pack"})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            data = json.load(response)
    except Exception:
        raise ValueError("cannot verify official CI through GitHub") from None
    for run in data.get("workflow_runs", []):
        if (run.get("head_sha") == sha and run.get("head_branch") == BRANCH
                and run.get("event") == "push" and run.get("conclusion") == "success"
                and run.get("status") == "completed"
                and run.get("repository", {}).get("full_name") == REPOSITORY
                and run.get("head_repository", {}).get("full_name") == REPOSITORY):
            return
    raise ValueError("no successful official branch push CI found for the requested SHA")


def read_key(path):
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    fd = os.open(path, flags)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise ValueError("key file must be a private regular file owned by the current user")
        raw = stream.read(1025)
    try:
        encoded = raw.strip().decode("ascii")
        key = base64.b64decode(encoded, validate=True)
    except (ValueError, UnicodeError):
        raise ValueError("key file must contain a base64 Ed25519 private key") from None
    if len(raw) > 1024 or len(key) != 64:
        raise ValueError("key file must contain a base64 64-byte Ed25519 private key")
    return encoded


def publish_no_replace(source, destination):
    libc = ctypes.CDLL(None, use_errno=True)
    if sys.platform == "linux" and hasattr(libc, "renameat2"):
        result = libc.renameat2(-100, os.fsencode(source), -100, os.fsencode(destination), 1)
    elif sys.platform == "darwin" and hasattr(libc, "renamex_np"):
        result = libc.renamex_np(os.fsencode(source), os.fsencode(destination), 4)
    else:
        raise ValueError("atomic no-replace directory publication is unsupported on this host")
    if result != 0:
        raise ValueError(f"cannot publish bundle without replacement (errno {ctypes.get_errno()})")
    fd = os.open(destination.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def publish_package(package, destination):
    # Linux needs owner write permission to update ".." across parents.
    # Keep the staging directory private through rename and expose only
    # the already complete package via its original directory descriptor.
    fd = os.open(package, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fchmod(fd, 0o700)
        publish_no_replace(package, destination)
        os.fchmod(fd, 0o555)
        os.fsync(fd)
    finally:
        os.close(fd)


def main():
    parser = argparse.ArgumentParser(description="Build a signed development update from an official CI-verified commit.")
    parser.add_argument("--sha", required=True)
    parser.add_argument("--inbox", required=True, type=pathlib.Path, help="existing absolute update inbox")
    parser.add_argument("--key-file", required=True, type=pathlib.Path, help="private file containing a dedicated dev key in base64")
    parser.add_argument("--key-id", required=True, help="dedicated signing key ID beginning with dev-")
    machine = platform.machine().lower()
    default_arch = {"x86_64": "amd64", "aarch64": "arm64", "arm64": "arm64"}.get(machine)
    parser.add_argument("--arch", choices=("amd64", "arm64"), default=default_arch, required=default_arch is None)
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9a-f]{40}", args.sha):
        raise ValueError("SHA must be a full lowercase Git commit")
    if not re.fullmatch(r"dev-[A-Za-z0-9][A-Za-z0-9._-]{0,59}", args.key_id):
        raise ValueError("key ID must identify a dedicated dev- key")
    inbox = args.inbox
    if not inbox.is_absolute() or inbox.resolve() != inbox or not inbox.is_dir():
        raise ValueError("inbox must be an existing absolute directory without symlinks")
    info = inbox.stat()
    traverse = 0o100 if info.st_uid == 10001 else 0o010 if info.st_gid == 10001 else 0o001
    if not info.st_mode & traverse:
        raise ValueError("inbox must be traversable by UID 10001")
    destination = inbox / args.sha
    if os.path.lexists(destination):
        raise ValueError("bundle already exists; refusing to overwrite")
    if not args.key_file.is_absolute():
        raise ValueError("key file must be an absolute path")
    key_path = args.key_file
    if key_path.is_symlink():
        raise ValueError("key file must not be a symlink")

    env = {key: value for key, value in os.environ.items() if not key.startswith("IR_RELEASE_SIGNING_")}
    env["GIT_NO_REPLACE_OBJECTS"] = "1"
    def output(*command, cwd=None):
        return subprocess.check_output(command, cwd=cwd, env=env, text=True).strip()
    repo = pathlib.Path(output("git", "rev-parse", "--show-toplevel"))
    if key_path.resolve().is_relative_to(repo) or key_path.resolve().is_relative_to(inbox):
        raise ValueError("keep the private key outside the repository and inbox")
    if output("git", "cat-file", "-t", args.sha, cwd=repo) != "commit":
        raise ValueError("requested commit is not available locally")
    verify_ci(args.sha)
    build_time = output("git", "show", "-s", "--format=%cI", args.sha, cwd=repo)
    datetime.datetime.fromisoformat(build_time)
    version = "0.2.0-dev.g" + args.sha
    tag = "ir-dev-pack:" + uuid.uuid4().hex
    container = None
    with tempfile.TemporaryDirectory(prefix="ir-dev-pack-") as work, tempfile.TemporaryDirectory(prefix=".dev-pack-", dir=inbox) as staging:
        work = pathlib.Path(work)
        source = work / "source"
        source.mkdir()
        archive = work / "source.tar"
        subprocess.run(["git", "archive", "--format=tar", "-o", str(archive), args.sha], cwd=repo, env=env, check=True)
        subprocess.run(["tar", "-xf", str(archive), "-C", str(source)], env=env, check=True)
        try:
            subprocess.run(["docker", "build", "--platform", "linux/" + args.arch, "--tag", tag,
                "--build-arg", "VERSION=" + version, "--build-arg", "COMMIT=" + args.sha,
                "--build-arg", "BUILD_TIME=" + build_time, "--build-arg", "RELEASE_CHANNEL=prerelease",
                str(source)], env=env, check=True)
            image = json.loads(output("docker", "image", "inspect", tag))[0]
            labels = image["Config"]["Labels"]
            if (image["Os"] != "linux" or image["Architecture"] != args.arch
                    or labels.get("org.opencontainers.image.revision") != args.sha
                    or labels.get("org.opencontainers.image.version") != version
                    or labels.get("com.integrated-recorder.release-channel") != "prerelease"):
                raise ValueError("built image identity does not match the verified commit")
            # Create from the immutable image ID, not the mutable tag.
            container = output("docker", "create", image["Id"])
            files = {}
            for role, location in ROLES.items():
                target = work / role
                subprocess.run(["docker", "cp", container + ":" + location, str(target)], env=env, check=True)
                if not target.is_file() or target.is_symlink():
                    raise ValueError("image role is not a regular file")
                files[role] = target
            pack = work / "release-pack"
            host_os, host_arch = output("go", "env", "GOHOSTOS", "GOHOSTARCH").splitlines()
            build_env = dict(env, GOOS=host_os, GOARCH=host_arch, CGO_ENABLED="0")
            subprocess.run(["go", "build", "-trimpath", "-o", str(pack), "./cmd/release-pack"], cwd=repo, env=build_env, check=True)
            key = read_key(key_path)
            signing_env = dict(env, IR_RELEASE_SIGNING_PRIVATE_KEY_BASE64=key)
            package = pathlib.Path(staging) / "package"
            command = [str(pack), "-version", version, "-commit", args.sha, "-build-time", build_time,
                       "-channel", "prerelease", "-platform", "linux", "-architecture", args.arch,
                       "-key-id", args.key_id, "-output", str(package)]
            for role, path in files.items():
                command.extend(["-" + role, str(path)])
            try:
                subprocess.run(command, env=signing_env, check=True)
            finally:
                signing_env.pop("IR_RELEASE_SIGNING_PRIVATE_KEY_BASE64", None)
                del key
            for entry in package.iterdir():
                entry.chmod(0o555 if entry.name.startswith(tuple(role + "-" for role in ROLES)) else 0o444)
            publish_package(package, destination)
            print("Published development bundle:", destination)
        finally:
            if container:
                subprocess.run(["docker", "rm", "-v", container], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            subprocess.run(["docker", "image", "rm", tag], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


try:
    main()
except (ValueError, OSError, subprocess.CalledProcessError, KeyError, IndexError) as error:
    # Subprocess exceptions may contain command arguments. Never print them.
    message = str(error) if isinstance(error, ValueError) else "operation failed"
    print("Development packaging failed:", message, file=sys.stderr)
    sys.exit(1)
PYTHON
