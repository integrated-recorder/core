"""Prepare a pinned public release for an existing v0.2 development Host.

This does not restart Docker or activate anything. Keep release verification
in the Host. Only the dedicated read-only directory is a release source.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shlex
import sys
import tempfile

import install

COMMIT = "46f5f4b092755bfd9bcc08e7f8b45bb40376c866"
VERSION = "0.2.0"
# Pin the reviewed publication, including the public key, independently of
# subsequent downloads. The Host additionally verifies Ed25519 at Check/Stage.
SUMS_SHA256 = "c9e8b5072a3fe0146a5ed52dbd9095ced7b9ba5ab2e8bcd3e09ae3397ad03cac"
URL = install.REPOSITORY_SOURCE + "/releases/download/v" + VERSION + "/"
MOUNT = "/run/ir-stable-0.2.0"
ROLES = {"runtime-host", "control-plane", "recorder-engine", "adapter-runtime"}


def require(ok, reason):
    if not ok:
        raise install.InstallError(reason)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def prepare_bundle(root, arch, api):
    require(arch in ("amd64", "arm64"), "Unsupported Linux architecture.")
    bundle = root / ("web-release-" + VERSION)
    sums = api.read(URL + "SHA256SUMS", "application/octet-stream", 8192)
    require(sha(sums) == SUMS_SHA256, "Release checksum list differs from the verified publication.")
    hashes = {name: digest for digest, name in (line.split() for line in sums.decode().splitlines())}
    target = "linux-" + arch
    files = {"release.json": "release-" + target + ".json",
             "release.json.sig": "release-" + target + ".json.sig",
             "release-trust.json": "release-trust.json"}
    files.update({role + "-" + target: role + "-" + target for role in ROLES})
    exists = os.path.lexists(bundle)
    if exists:
        require(not bundle.is_symlink() and bundle.is_dir() and
                set(p.name for p in bundle.iterdir()) == set(files), "Unexpected release directory.")
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        folder = bundle if exists else Path(tmp) / "package"
        if not exists:
            folder.mkdir()
        for name, asset in files.items():
            path = folder / name
            if not exists:
                data = api.read(URL + asset, "application/octet-stream", 128 << 20)
                require(sha(data) == hashes[asset], "Invalid release asset: " + asset)
                path.write_bytes(data)
                path.chmod(0o444)
            require(not path.is_symlink() and path.is_file() and
                    sha(path.read_bytes()) == hashes[asset], "Invalid local asset: " + name)
        manifest = json.loads((folder / "release.json").read_bytes())
        keys = json.loads((folder / "release-trust.json").read_bytes())
        require(manifest["channel"] == "stable" and manifest["release_version"] == VERSION
                and manifest["commit"] == COMMIT and manifest["platform"] == "linux"
                and manifest["architecture"] == arch and len(keys) == 1
                and manifest["key_id"] == keys[0]["key_id"], "Unexpected release identity.")
        if not exists:
            folder.chmod(0o755)
            folder.rename(bundle)
    return bundle, keys[0]


def configure(original, meta, bundle, key):
    configured = meta.get("dev_updates")
    keys = list(configured["keys"]) if configured else []
    require(all(item["key_id"] != key["key_id"] for item in keys), "Conflicting signing key ID.")
    trust = "      IR_RELEASE_TRUSTED_KEYS_JSON: "
    prior = trust + install.quote_yaml(json.dumps(keys) if configured else "")
    replacement = trust + install.quote_yaml(json.dumps(keys + [key]))
    if configured:
        prior += '\n      IR_DEVELOPMENT_UPDATES: "1"\n      IR_RELEASE_BUNDLE_DIR: /run/ir-dev-updates'
    replacement += '\n      IR_DEVELOPMENT_UPDATES: "0"\n      IR_RELEASE_BUNDLE_DIR: ' + MOUNT
    anchor = "\n    volumes:\n"
    require(original.count(prior + "\n") == 1 and original.count(anchor) == 1
            and original.count("IR_RELEASE_BUNDLE_DIR:") == int(bool(configured))
            and original.count("IR_DEVELOPMENT_UPDATES:") == int(bool(configured))
            and MOUNT not in original, "Unexpected Compose update settings. Nothing replaced.")
    mount = f"""      - type: bind
        source: {install.quote_yaml(str(bundle))}
        target: {MOUNT}
        read_only: true
        bind:
          create_host_path: false
"""
    return original.replace(prior + "\n", replacement + "\n").replace(anchor, anchor + mount)


def check_restart_pins(labels, state, providers):
    active = state["generations"][state["active_generation_id"]]
    require(active["state"] == "active" and not state.get("staged_generation_id")
            and not state.get("activation_previous_generation_id"),
            "An application transition is in progress.")
    instance = providers["storage_instances"][active["storage_instance_id"]]
    if instance["desired_set_id"] != active["storage_provider_set_id"]:
        require(labels.get("com.integrated-recorder.stable-web-pins") == "1",
                "This Host would switch inherited provider pins on restart. "
                "Upgrade the development Host with the documented installer command first.")


def prepare(root):
    meta = install.load_metadata(root / "deployment.json")
    require(meta and meta["repository"] == install.REPOSITORY
            and meta["release"].get("development_branch") == install.DEV_BRANCH
            and not os.path.lexists(root / "deployment.pending.json"), "Expected an existing non-pending development installation.")
    require(root.stat().st_uid == os.getuid() and not root.stat().st_mode & 0o022,
            "Run as the installation owner with a protected installation directory.")
    compose = root / "compose.yaml"
    backup = root / "compose.before-stable-0.2.0.yaml"
    require(compose.is_file() and not compose.is_symlink() and not backup.is_symlink(), "Unexpected Compose path.")
    command = ["docker", "compose", "--project-name", meta["compose_project"], "-f", str(compose)]
    cid = install.run(command + ["ps", "-q", "archiver"]).stdout.split()
    require(len(cid) == 1, "Expected one running Recorder.")
    def inspect(field):
        return json.loads(install.run(["docker", "inspect", "--format", "{{json " + field + "}}", cid[0]]).stdout)
    labels = inspect(".Config.Labels")
    require(labels.get("com.docker.compose.project.config_files") == str(compose)
            and inspect(".Config.Image") == meta["image"]
            and inspect(".Image") == install.run(["docker", "image", "inspect", "--format", "{{.Id}}", meta["image"]]).stdout.strip(),
            "Unexpected Compose override or changed image. Preserve current deployment.")
    mounts = {m["Destination"]: m for m in inspect(".Mounts")}
    archive = mounts["/data/recordings"]
    require(mounts["/data"].get("Name") == meta["state_volume"]
            and archive["RW"] and (archive.get("Name") == meta["recordings_volume"] if meta.get("recordings_volume")
                                   else archive["Type"] == "bind" and archive["Source"] == meta["recordings_dir"]),
            "Live mounts differ from installer state. Do not recreate this container.")
    ports = inspect(".HostConfig.PortBindings")
    for internal, external in ((install.CONTAINER_HTTP_PORT, meta["port"]),
                               (install.CONTAINER_HTTPS_PORT, meta["https_port"])):
        require(ports.get(f"{internal}/tcp") == [{"HostIp": meta["bind"], "HostPort": str(external)}],
                "Live network binding differs from deployment metadata.")
    def runtime_state(name):
        return json.loads(install.run(["docker", "exec", cid[0], "cat", "/data/runtime/" + name]).stdout)
    check_restart_pins(labels, runtime_state("state/generations.json"), runtime_state("storage-providers/state.json"))
    current = compose.read_text()
    original = backup.read_text() if backup.exists() else current
    bundle, key = prepare_bundle(root, meta["architecture"], install.GitHub())
    new = configure(original, meta, bundle, key)
    require(current in (original, new), "Compose changed since preparation.")
    if current != new:
        with tempfile.TemporaryDirectory(dir=root) as tmp:
            candidate = Path(tmp) / "compose.yaml"
            candidate.write_text(new)
            install.run(command[:-1] + [str(candidate), "--project-directory", str(root), "config", "-q"])
        require(compose.read_text() == current and not os.path.lexists(root / "deployment.pending.json"),
                "Installation changed during preparation.")
        if not backup.exists():
            install.atomic_write(backup, original.encode())
        install.atomic_write(compose, new.encode())
    print("Prepared stable", VERSION, COMMIT, "without restarting any container.")
    print("After backups and stopping recordings, run:")
    print(shlex.join(command + ["up", "-d", "--no-deps", "--no-build", "--pull", "never",
                                "--wait", "--wait-timeout", str(install.COMPOSE_WAIT_SECONDS), "archiver"]))
    print("Then open /system/updates and check, stage and activate the verified release.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--install-dir", type=Path, required=True)
    try:
        prepare(parser.parse_args().install_dir.expanduser().resolve(strict=True))
    except (install.InstallError, ValueError, KeyError, TypeError, OSError) as exc:
        sys.exit(str(exc) if isinstance(exc, install.InstallError) else "Cannot verify local settings or release files.")
