"""Release gate for the October 2026 Core signing root, independent of downloads."""
import base64
import hashlib
import json
import sys
from pathlib import Path

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

KEY_ID = "ir-core-ed25519-2026-10-08"
KEY = "WeO167ieO4UVXxB3otl0V6mK0v3budNB7cwQhz2kq+I="
ROLES = ("runtime-host", "control-plane", "recorder-engine", "adapter-runtime")


def require(ok, detail):
    if not ok:
        raise SystemExit("Release validation failed: " + detail)


def verify(root, version, commit):
    # The release publisher uploads dist/*. Do not let an extra file ride
    # along with otherwise valid signed manifests and checksums.
    expected = {"release-trust.json"}
    for arch in ("amd64", "arm64"):
        expected.update((f"release-linux-{arch}.json", f"release-linux-{arch}.json.sig"))
        expected.update(f"{role}-linux-{arch}" for role in ROLES)
    require({p.name for p in root.iterdir()} == expected | {"SHA256SUMS"}
            and all(p.is_file() and not p.is_symlink() for p in root.iterdir()), "unexpected release files")
    public = Ed25519PublicKey.from_public_bytes(base64.b64decode(KEY, validate=True))
    trust = "release-trust.json"
    require(json.loads((root / trust).read_bytes()) == [{"key_id": KEY_ID, "public_key_base64": KEY}], trust)
    for arch in ("amd64", "arm64"):
        platform = "linux-" + arch
        name = "release-" + platform + ".json"
        raw = (root / name).read_bytes()
        public.verify(base64.b64decode((root / (name + ".sig")).read_bytes().strip(), validate=True), raw)
        manifest = json.loads(raw)
        require([manifest[k] for k in ("release_version", "commit", "channel", "platform", "architecture", "key_id")]
                == [version, commit, "stable", "linux", arch, KEY_ID], name)
        require(sorted(a["role"] for a in manifest["artifacts"]) == sorted(ROLES), name)
        for item in manifest["artifacts"]:
            filename = item["role"] + "-" + platform
            payload = root / filename
            require(item["filename"] == filename and payload.stat().st_size == item["size"] > 0
                    and hashlib.sha256(payload.read_bytes()).hexdigest() == item["sha256"], filename)
    lines = (root / "SHA256SUMS").read_text().splitlines()
    require(len(lines) == len(expected), "checksum count")
    for line in lines:
        digest, filename = line.split()
        require(filename in expected and hashlib.sha256((root / filename).read_bytes()).hexdigest() == digest,
                "duplicate, missing or damaged asset")
        expected.remove(filename)
    print("Verified 13 checksums, both Ed25519 signatures and artifact identities", version, commit)


if __name__ == "__main__":
    verify(Path(sys.argv[1]), sys.argv[2], sys.argv[3])
