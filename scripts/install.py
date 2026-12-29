#!/usr/bin/env python3
"""Install the official Integrated Recorder release as an isolated Compose project."""

from __future__ import annotations

import argparse
import base64
import datetime as dt
import http.client
import importlib.util
import ipaddress
import json
import mmap
import os
import re
import shutil
import socket
import ssl
import stat
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Callable, Iterable


REPOSITORY = "integrated-recorder/core"
REPOSITORY_URL = "https://github.com/integrated-recorder/core.git"
REPOSITORY_SOURCE = "https://github.com/integrated-recorder/core"
DEV_BRANCH = "feat/v0.2-m0-foundation"
DEV_BASE = "bcb21fdecc3570d0f984df17729fb0d05f279ac2"
DEV_PREFIX = "v0.2.0-dev.g"
API_ROOT = "https://api.github.com/repos/integrated-recorder/core"
COMPOSE_PROJECT = "integrated-recorder"
STATE_VOLUME = "integrated-recorder_application-state"
CONTAINER_UID = 10001
CONTAINER_GID = 10001
CONTAINER_HTTP_PORT = 8080
CONTAINER_HTTPS_PORT = 8443
COMPOSE_WAIT_SECONDS = 1920
CONTAINER_TURN_SECRET_FILE = "/run/secrets/ir-peer-turn-secret"
MAX_ICE_URLS = 8
MAX_TURN_SECRET_BYTES = 1024
MANIFEST_ROLES = ("runtime-host", "control-plane", "recorder-engine", "adapter-runtime")
SEMVER = re.compile(
    r"^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)"
    r"(?:-(?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)"
    r"(?:\.(?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*))*)?"
    r"(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$"
)
SHA256 = re.compile(r"^[0-9a-f]{64}$")
COMMIT_SHA = re.compile(r"^[0-9a-f]{40}$")
KEY_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
STABLE_VERSION = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
# Keep in sync with scripts/verify_stable_assets.py. This root is shipped in
# the installer and never obtained from a release download.
OFFICIAL_RELEASE_KEY_ID = "ir-core-ed25519-2026-10-08"
OFFICIAL_RELEASE_PUBLIC_KEY = "WeO167ieO4UVXxB3otl0V6mK0v3budNB7cwQhz2kq+I="


class InstallError(RuntimeError):
    pass


def default_install_dir() -> Path:
    if sys.platform == "darwin":
        return Path.home() / "Library" / "Application Support" / "Integrated Recorder"
    xdg = os.environ.get("XDG_DATA_HOME")
    return (Path(xdg) if xdg else Path.home() / ".local" / "share") / "integrated-recorder"


def absolute_path(value: str | Path, label: str) -> Path:
    try:
        path = Path(value).expanduser()
    except (RuntimeError, ValueError):
        raise InstallError(f"Cannot expand {label}; provide an absolute path on the Docker host.") from None
    if not path.is_absolute():
        raise InstallError(f"{label} must be an absolute path beginning with / on the Docker host: {value}")
    try:
        return path.resolve(strict=False)
    except (OSError, RuntimeError, ValueError) as exc:
        raise InstallError(f"Cannot resolve {label}; check the absolute path and its permissions ({getattr(exc, 'strerror', None) or 'path error'}).") from None


def validate_release_tag(tag: str) -> None:
    if not SEMVER.fullmatch(tag):
        raise InstallError("Release tag must be a version tag such as v0.1.0-rc.8.")


def channel_for_tag(tag: str, prerelease: bool) -> str:
    validate_release_tag(tag)
    channel = "prerelease" if "-" in tag.split("+", 1)[0] else "stable"
    if prerelease != (channel == "prerelease"):
        raise InstallError("GitHub release prerelease flag does not match its version tag.")
    return channel


def parse_timestamp(value: str) -> dt.datetime:
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise InstallError("The selected release commit has an invalid committer timestamp.") from None
    if parsed.tzinfo is None:
        raise InstallError("The selected release commit timestamp has no timezone.")
    return parsed


def select_release(releases: Iterable[dict[str, Any]], version: str | None = None) -> dict[str, Any]:
    published = [
        release for release in releases
        if not release.get("draft") and release.get("published_at") and release.get("tag_name")
    ]
    if version:
        validate_release_tag(version)
        matches = [release for release in published if release.get("tag_name") == version]
        if not matches:
            raise InstallError(f"Official published release {version} was not found (or is a draft).")
        selected = matches[0]
        channel_for_tag(version, bool(selected.get("prerelease")))
        return selected

    stable = [release for release in published if not release.get("prerelease")]
    candidates = stable or [release for release in published if release.get("prerelease")]
    if not candidates:
        raise InstallError("No published official stable or prerelease release is available.")
    candidates.sort(key=lambda release: release.get("published_at") or "", reverse=True)
    selected = candidates[0]
    channel_for_tag(selected["tag_name"], bool(selected.get("prerelease")))
    return selected


def pinned_release_decision(
    current: dict[str, Any] | None,
    pending: dict[str, Any] | None,
    requested_version: str | None,
    upgrade: bool,
) -> tuple[str, dict[str, Any] | None]:
    """Return (policy, stored release); network selection is performed by the caller."""
    if pending is not None:
        pending_tag = pending.get("tag")
        if current is not None and pending_tag != current.get("tag") and not upgrade:
            raise InstallError("A previous application upgrade is pending; pass --upgrade to resume it.")
        if requested_version and requested_version != pending.get("tag") and not upgrade:
            raise InstallError("A different version is pending; pass --upgrade to select another release.")
        if not upgrade or not requested_version or requested_version == pending_tag:
            return "resume-pending", pending
    if current is not None and not upgrade:
        if requested_version and requested_version != current.get("tag"):
            raise InstallError("This installation is pinned. Pass --upgrade to change its application release.")
        return "preserve-current", current
    if upgrade:
        return "select-upgrade", None
    return "select-fresh", None


def choose_port(
    requested: int | None,
    existing: int | None = None,
    available: Callable[[int], bool] | None = None,
    default_port: int = 8080,
    option: str = "--port",
    bind: str = "127.0.0.1",
) -> int:
    available = available or (lambda port: bind_port_available(bind, port))
    if requested is not None:
        if not 1 <= requested <= 65535:
            raise InstallError("Host port must be between 1 and 65535.")
        if requested != existing and not available(requested):
            raise InstallError(f"Host port {requested} is unavailable. Choose another port with {option}.")
        return requested
    if existing is not None:
        return existing
    if available(default_port):
        return default_port
    try:
        family = socket.AF_INET6 if ":" in bind else socket.AF_INET
        with socket.socket(family, socket.SOCK_STREAM) as probe:
            probe.bind(socket_bind_address(bind, 0))
            return int(probe.getsockname()[1])
    except OSError:
        raise InstallError(
            f"No available host port could be selected on bind address {bind}; "
            f"confirm the address is assigned locally or specify {option} explicitly."
        ) from None


def local_port_available(port: int) -> bool:
    return bind_port_available("127.0.0.1", port)


def socket_bind_address(bind: str, port: int) -> tuple[Any, ...]:
    family = socket.AF_INET6 if ":" in bind else socket.AF_INET
    return (bind, port, 0, 0) if family == socket.AF_INET6 else (bind, port)


def bind_port_available(bind: str, port: int) -> bool:
    family = socket.AF_INET6 if ":" in bind else socket.AF_INET
    with socket.socket(family, socket.SOCK_STREAM) as probe:
        try:
            probe.bind(socket_bind_address(bind, port))
            return True
        except OSError as exc:
            if exc.errno in (1, 13):
                raise InstallError(f"Cannot verify port {port} on bind address {bind}; check it from an environment with local socket access.") from None
            return False


def normalize_bind(value: str) -> str:
    try:
        return ipaddress.ip_address(value).compressed
    except ValueError:
        raise InstallError("--bind must be an IPv4 or IPv6 interface address such as 127.0.0.1 or 0.0.0.0.") from None


def runtime_probe_host(bind: str) -> str:
    """Return a connectable address for a listener bound to ``bind``.

    Wildcard addresses are listen-only addresses, so probe the matching
    loopback family. Specific IPv4/IPv6 binds must be checked through that
    same interface; using 127.0.0.1 would not reach a Tailscale/LAN-only bind.
    """
    address = ipaddress.ip_address(bind)
    if address.is_unspecified:
        return "::1" if address.version == 6 else "127.0.0.1"
    return address.compressed


def runtime_probe_url(bind: str, port: int, path: str) -> str:
    host = runtime_probe_host(bind)
    if ":" in host:
        # RFC 6874 requires the percent sign in an IPv6 zone identifier to be
        # escaped when it appears in a URL authority.
        host = host.replace("%", "%25")
        host = f"[{host}]"
    return f"http://{host}:{port}{path}"


def parse_ice_urls(value: str | None, allowed_schemes: tuple[str, ...], label: str) -> list[str]:
    if value is None or not value.strip():
        return []
    entries = [entry.strip() for entry in value.split(",")]
    # Keep the raw URI grammar aligned with peertransport.validICEURLs.
    # Never put a discarded path, userinfo, or query field into Compose.
    if len(entries) > MAX_ICE_URLS or len(",".join(entries)) > 4096:
        raise InstallError(f"{label} allows at most {MAX_ICE_URLS} ICE URLs and 4096 bytes.")
    for entry in entries:
        match = re.fullmatch(
            r"([a-zA-Z]+):([a-zA-Z0-9.-]+|\[[0-9a-fA-F:.]+\])(?::([0-9]{1,5}))?(?:\?transport=(tcp|udp))?",
            entry,
        )
        if not match or len(entry) > 2048:
            raise InstallError(f"{label} requires scheme:host[:port], without credentials or paths.")
        scheme, host, port, transport = match.groups()
        scheme = scheme.lower()
        if scheme == "stuns":
            raise InstallError(f"{label} cannot use STUN over TLS with this ICE implementation. No downgrade was made.")
        if scheme not in allowed_schemes or (transport and scheme not in ("turn", "turns")):
            raise InstallError(f"{label} contains an unsupported ICE scheme or transport.")
        if port and not 1 <= int(port) <= 65535:
            raise InstallError(f"{label} contains an invalid ICE port.")
        if host.startswith("["):
            try:
                ipaddress.IPv6Address(host[1:-1])
            except ValueError:
                raise InstallError(f"{label} contains an invalid IPv6 address.") from None
        else:
            name = host.removesuffix(".")
            if len(name) > 253 or any(not re.fullmatch(r"[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?", part)
                                     for part in name.split(".")):
                raise InstallError(f"{label} contains an invalid ICE hostname.")
    return entries


def validate_private_turn_secret(path: Path) -> Path:
    # Resolve parent aliases (e.g. /var on macOS), but never follow the
    # secret file itself. Match the Control Plane's regular-file requirement.
    if not path.is_absolute():
        raise InstallError("TURN shared-secret file requires an absolute path.")
    try:
        path = path.parent.resolve(strict=True) / path.name
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077:
            raise InstallError("TURN shared-secret file must be a regular file with owner-only permissions (for example mode 0600).")
        # The host installer may not be UID 10001. Do not read the secret:
        # the mounted file is validated by the actual candidate Control Plane.
        if not 32 <= info.st_size <= MAX_TURN_SECRET_BYTES:
            raise InstallError("TURN shared-secret file must be 32 to 1024 bytes including line endings.")
        return path
    except InstallError:
        raise
    except OSError:
        raise InstallError("TURN shared-secret file could not be safely read.") from None


def _unique_config_fields(pairs):
    result = {}
    for name, value in pairs:
        if name in result:
            raise ValueError
        result[name] = value
    return result


def _identity_origin(raw: str) -> str:
    # Only public configuration goes into Compose. Never accept userinfo,
    # query credentials, ambiguous host spellings or environment expressions.
    if not isinstance(raw, str) or not re.fullmatch(r"https://[a-zA-Z0-9.:-]+/?|https://\[[0-9a-fA-F:]+\](?::[0-9]+)?/?", raw):
        raise ValueError
    parsed = urllib.parse.urlsplit(raw)
    host = parsed.hostname or ""
    if not host or parsed.port == 0 or parsed.netloc.endswith(":"):
        raise ValueError
    try:
        return str(ipaddress.ip_address(host))
    except ValueError:
        if len(host) > 253 or any(not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label) for label in host.split(".")):
            raise ValueError
        return host


def identity_network_settings(args: argparse.Namespace, prior: dict[str, Any] | None) -> dict[str, Any]:
    """Pin a single out-of-band public configuration, never a mutable file reference."""
    if args.disable_identity_network:
        return {}
    config = (prior or {}).get("identity_network", {})
    try:
        if args.identity_network_config is not None:
            path = Path(args.identity_network_config)
            if not path.is_file():
                raise ValueError
            with path.open("rb") as source:
                raw = source.read(49153)
            if len(raw) > 49152:
                raise ValueError
            config = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_config_fields)
        elif config == {}:
            return {}
        if not isinstance(config, dict) or set(config) != {"discovery", "threshold", "witnesses"}:
            raise ValueError
        providers, witnesses, threshold = config["discovery"], config["witnesses"], config["threshold"]
        if not isinstance(providers, list) or not 2 <= len(providers) <= 8:
            raise ValueError
        if not isinstance(witnesses, list) or type(threshold) is not int or not 2 <= len(witnesses) <= 16 or not len(witnesses) // 2 < threshold <= len(witnesses):
            raise ValueError
        hosts = {_identity_origin(provider) for provider in providers}
        if len(hosts) != len(providers):
            raise ValueError
        keys = set()
        for item in witnesses:
            if not isinstance(item, dict) or set(item) != {"url", "public_key"}:
                raise ValueError
            host = _identity_origin(item["url"])
            key = item["public_key"]
            if host in hosts or not isinstance(key, str) or not re.fullmatch(r"[A-Za-z0-9_-]{43}", key) or key in keys:
                raise ValueError
            decoded = base64.urlsafe_b64decode(key + "=")
            if len(decoded) != 32 or base64.urlsafe_b64encode(decoded).decode("ascii").rstrip("=") != key:
                raise ValueError
            hosts.add(host)
            keys.add(key)
        return config
    except (OSError, ValueError, RecursionError):
        raise InstallError("Invalid identity network configuration. Supply distinct HTTPS Discovery and Witness origins, a strict majority quorum and unique public Ed25519 pins.") from None


def peer_ice_settings(args: argparse.Namespace, existing: dict[str, Any] | None) -> dict[str, Any]:
    prior = (existing or {}).get("peer_ice", {})
    if not isinstance(prior, dict):
        raise InstallError("Stored peer networking settings are invalid; refusing to replace deployment metadata.")
    known = {"stun_urls", "turn_urls", "turn_secret_file", "credential_ttl", "relay_only"}
    if set(prior) - known:
        raise InstallError("Stored peer networking settings contain unknown fields.")
    if args.disable_peer_ice:
        if any(value is not None for value in (args.peer_stun_urls, args.peer_turn_urls, args.peer_turn_secret_file, args.peer_turn_credential_ttl, args.peer_ice_relay_only)):
            raise InstallError("--disable-peer-ice cannot be combined with peer ICE configuration options.")
        return {}
    prior_stun = prior.get("stun_urls", [])
    prior_turn = prior.get("turn_urls", [])
    prior_secret = prior.get("turn_secret_file", "")
    prior_ttl = prior.get("credential_ttl", "")
    prior_relay = prior.get("relay_only", False)
    if (not isinstance(prior_stun, list) or any(not isinstance(item, str) for item in prior_stun)
            or not isinstance(prior_turn, list) or any(not isinstance(item, str) for item in prior_turn)
            or not isinstance(prior_secret, str) or not isinstance(prior_ttl, str) or not isinstance(prior_relay, bool)):
        raise InstallError("Stored peer networking settings are malformed; refusing to rewrite the Compose configuration.")
    result = {
        "stun_urls": parse_ice_urls(args.peer_stun_urls if args.peer_stun_urls is not None else ",".join(prior_stun),
                                    ("stun",), "STUN URLs"),
        "turn_urls": parse_ice_urls(args.peer_turn_urls if args.peer_turn_urls is not None else ",".join(prior_turn),
                                    ("turn", "turns"), "TURN URLs"),
        "turn_secret_file": prior_secret,
        "credential_ttl": prior_ttl,
        "relay_only": prior_relay,
    }
    if result["turn_secret_file"] and args.peer_turn_secret_file is None:
        result["turn_secret_file"] = str(validate_private_turn_secret(Path(result["turn_secret_file"])))
    if result["credential_ttl"] and not re.fullmatch(r"(?:[1-9]|10)m", result["credential_ttl"]):
        raise InstallError("Stored TURN credential TTL is invalid.")
    if args.peer_turn_secret_file is not None:
        if not args.peer_turn_secret_file.strip():
            result["turn_secret_file"] = ""
        else:
            result["turn_secret_file"] = str(validate_private_turn_secret(Path(args.peer_turn_secret_file)))
    if args.peer_turn_credential_ttl is not None:
        ttl = args.peer_turn_credential_ttl.strip()
        if not re.fullmatch(r"(?:[1-9]|10)m", ttl):
            raise InstallError("--peer-turn-credential-ttl must be from 1m through 10m.")
        result["credential_ttl"] = ttl
    if args.peer_ice_relay_only is not None:
        result["relay_only"] = bool(args.peer_ice_relay_only)
    turn_urls = result["turn_urls"]
    secret_file = result["turn_secret_file"]
    if turn_urls and not secret_file:
        raise InstallError("TURN URLs require --peer-turn-secret-file with a private shared-secret file.")
    if secret_file and not turn_urls:
        raise InstallError("A TURN shared-secret file requires at least one TURN URL.")
    if result["relay_only"] and not turn_urls:
        raise InstallError("Relay-only ICE requires configured TURN URLs and a shared-secret file.")
    if not turn_urls and not result["stun_urls"]:
        return {}
    return result


def docker_architecture(value: str) -> str:
    os_name, sep, arch = value.strip().lower().partition("/")
    if not sep or os_name != "linux":
        raise InstallError("Docker must target a Linux engine.")
    normalized = {"x86_64": "amd64", "x64": "amd64", "aarch64": "arm64"}.get(arch, arch)
    if normalized not in ("amd64", "arm64"):
        raise InstallError(f"Docker engine architecture {arch or 'unknown'} is unsupported; use Linux amd64 or arm64.")
    return normalized


def validate_manifest(
    data: bytes,
    release: dict[str, Any],
    commit: str,
    architecture: str,
    commit_timestamp: str | None = None,
) -> dict[str, Any]:
    if not data or len(data) > 256 * 1024:
        raise InstallError("The official release manifest is empty or exceeds the supported size.")
    try:
        manifest = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise InstallError("The official release manifest is not valid JSON.") from None
    tag = release["tag_name"]
    channel = channel_for_tag(tag, bool(release.get("prerelease")))
    if (
        manifest.get("manifest_schema_version") != 1
        or not isinstance(manifest.get("key_id"), str)
        or not KEY_ID.fullmatch(manifest["key_id"])
        or manifest.get("release_version") != tag[1:]
        or manifest.get("commit") != commit
        or manifest.get("channel") != channel
        or manifest.get("platform") != "linux"
        or manifest.get("architecture") != architecture
    ):
        raise InstallError("The signed-release manifest identity does not match the selected GitHub release and tag.")
    manifest_time = manifest.get("build_time")
    if not isinstance(manifest_time, str):
        raise InstallError("The official release manifest has no build timestamp.")
    if commit_timestamp is not None and parse_timestamp(manifest_time) != parse_timestamp(commit_timestamp):
        raise InstallError("The signed-release manifest timestamp does not match the selected commit.")
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, list) or len(artifacts) != len(MANIFEST_ROLES):
        raise InstallError("The official release manifest does not declare the expected application roles.")
    by_role: dict[str, Any] = {}
    for artifact in artifacts:
        if not isinstance(artifact, dict):
            raise InstallError("The official release manifest contains an invalid artifact entry.")
        role = artifact.get("role")
        filename = artifact.get("filename")
        if role not in MANIFEST_ROLES or role in by_role:
            raise InstallError("The official release manifest has missing or duplicate application roles.")
        if filename != f"{role}-linux-{architecture}":
            raise InstallError("The official release manifest artifact filename does not match its declared role.")
        if not isinstance(artifact.get("size"), int) or artifact["size"] <= 0 or not SHA256.fullmatch(str(artifact.get("sha256", ""))):
            raise InstallError("The official release manifest contains an invalid artifact size or digest.")
        by_role[role] = artifact
    if set(by_role) != set(MANIFEST_ROLES):
        raise InstallError("The official release manifest does not include every application role.")
    return manifest


def quote_yaml(value: str) -> str:
    # Compose interpolates dollar signs even inside quoted YAML scalars.
    return json.dumps(value.replace("$", "$$"), ensure_ascii=False)


def archive_mount(target: str, path: str, volume: str | None) -> str:
    if volume:
        return f"""      - type: volume
        source: recordings
        target: {target}
        volume:
          nocopy: true"""
    return f"""      - type: bind
        source: {quote_yaml(path)}
        target: {target}
        bind:
          create_host_path: false"""


def external_archive(volume: str | None) -> str:
    if not volume:
        return ""
    return f"""  recordings:
    external: true
    name: {quote_yaml(volume)}
"""


def existing_archive_volume(current, pending) -> str | None:
    """Adopt an existing Compose override only from the matching installer project."""
    if not current:
        return None
    saved = (pending or {}).get("recordings_volume") or current.get("recordings_volume")
    ids = run(["docker", "ps", "-aq", "--no-trunc", "--filter",
               f"label=com.docker.compose.project={COMPOSE_PROJECT}", "--filter",
               "label=com.docker.compose.service=archiver", "--filter",
               "label=com.docker.compose.oneoff=False"]).stdout.split()
    if len(ids) > 1:
        raise InstallError("Ambiguous archiver containers; existing mounts left untouched.")
    if ids:
        raw = run(["docker", "inspect", "--format", "{{json .Mounts}}", ids[0]]).stdout
        mounts = {item["Destination"]: item for item in json.loads(raw)}
        archive = mounts.get("/data/recordings", {})
        if mounts.get("/data", {}).get("Name") != STATE_VOLUME or not archive.get("RW"):
            raise InstallError("Unexpected application state or archive mount; refusing replacement.")
        if archive.get("Type") == "bind":
            if saved or archive.get("Source") != current["recordings_dir"]:
                raise InstallError("Live archive bind differs from deployment metadata.")
            return None
        name = archive.get("Name")
        if archive.get("Type") != "volume" or not name or (saved and name != saved):
            raise InstallError("Cannot identify the pinned archive volume.")
        # An override might also have changed public listeners. Never silently
        # expose a private deployment on the installer's old bind address.
        ports = json.loads(run(["docker", "inspect", "--format", "{{json .HostConfig.PortBindings}}", ids[0]]).stdout)
        def matches(meta):
            if not meta:
                return False
            addr = meta.get("bind", "127.0.0.1")
            expected = {f"{p}/tcp": [{"HostIp": addr, "HostPort": str(meta.get(key, p))}]
                        for p, key in ((CONTAINER_HTTP_PORT, "port"), (CONTAINER_HTTPS_PORT, "https_port"))}
            return ports == expected
        if not matches(current) and not matches(pending):
            raise InstallError("Existing Compose port bindings differ from installer metadata; no listeners changed.")
        saved = name
    elif not saved:
        raise InstallError("No archiver container to confirm the previous archive mount. Start the original Compose project first.")
    if not isinstance(saved, str) or saved == STATE_VOLUME or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]+", saved):
        raise InstallError("Invalid archive volume identity.")
    if run(["docker", "volume", "inspect", "--format={{.Name}}", saved]).stdout.strip() != saved:
        raise InstallError("The original archive volume must exist.")
    return saved


def dev_update_settings(args, prior, development):
    previous = (prior or {}).get("dev_updates")
    if bool(args.dev_update_dir) != bool(args.dev_trust_file):
        raise InstallError("Supply both --dev-update-dir and --dev-trust-file.")
    if not previous and not args.dev_update_dir:
        return None
    if not development:
        raise InstallError("Development update trust is restricted to development installations.")
    if args.dev_update_dir:
        directory = absolute_path(args.dev_update_dir, "development update inbox")
        try:
            raw = absolute_path(args.dev_trust_file, "public trust file").read_bytes()
            if len(raw) > 8192:
                raise ValueError
            keys = json.loads(raw)
            if not isinstance(keys, list) or len(keys) != 1:
                raise ValueError
            key = keys[0]
            if (not isinstance(key, dict) or set(key) != {"key_id", "public_key_base64"}
                    or not re.fullmatch(r"dev-[A-Za-z0-9][A-Za-z0-9_.-]{0,59}", key["key_id"])
                    or len(base64.b64decode(key["public_key_base64"], validate=True)) != 32):
                raise ValueError
        except (OSError, ValueError, TypeError):
            raise InstallError("Expected one dedicated Ed25519 public trust key.") from None
        config = {"directory": str(directory), "keys": keys}
        if previous and previous != config:
            raise InstallError("Existing development trust or inbox cannot be replaced during upgrade.")
        previous = config
    inbox = Path(previous["directory"])
    if not inbox.is_dir() or inbox.resolve() != inbox:
        raise InstallError("The development update inbox must already exist.")
    if any(not COMMIT_SHA.fullmatch(item.name) or item.is_symlink() or not item.is_dir()
           for item in inbox.iterdir()):
        raise InstallError("Use a dedicated inbox containing only development SHA directories.")
    return previous


def official_stable_update_defaults(config: dict[str, Any]) -> bool:
    release = config["release"]
    return bool(
        release.get("source") == REPOSITORY_SOURCE
        and release.get("channel") == "stable"
        and isinstance(release.get("version"), str)
        and STABLE_VERSION.fullmatch(release["version"])
        and release.get("tag") == "v" + release["version"]
        and not release.get("development_branch")
        and not config.get("dev_updates")
        and (not config.get("upgrade_bundled_local") or config.get("install_commit_id"))
    )


def stable_update_trust(config: dict[str, Any], keys: Any) -> tuple[Any, bool]:
    """Add the shipped root without replacing an operator's existing keys."""
    if not official_stable_update_defaults(config):
        return keys, False
    official = {"key_id": OFFICIAL_RELEASE_KEY_ID, "public_key_base64": OFFICIAL_RELEASE_PUBLIC_KEY}
    if keys is None or keys == []:
        return [official], True
    if not isinstance(keys, list) or any(not isinstance(key, dict) for key in keys):
        # Preserve unrecognized custom configuration without enabling automatic updates.
        return keys, False
    matching = [key for key in keys if key.get("key_id") == OFFICIAL_RELEASE_KEY_ID]
    if matching:
        return keys, all(key.get("public_key_base64") == OFFICIAL_RELEASE_PUBLIC_KEY for key in matching)
    if len(keys) >= 16:
        return keys, False
    return [*keys, official], True


def application_update_preference(prior: dict[str, Any] | None) -> bool:
    previous = (prior or {}).get("application_auto_update", True)
    if not isinstance(previous, bool):
        raise InstallError("Stored automatic application update preference is invalid.")
    value = os.environ.get("IR_APPLICATION_AUTO_UPDATE")
    if value is None:
        return previous
    if value not in ("0", "1"):
        raise InstallError("IR_APPLICATION_AUTO_UPDATE must be 0 or 1.")
    return value == "1"


def remove_development_trust(keys: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [key for key in keys if not str(key.get("key_id", "")).startswith("dev-")]


def render_compose(config: dict[str, Any]) -> str:
    release = config["release"]
    source_dir = quote_yaml(str(config["source_dir"]))
    volume = config.get("recordings_volume")
    dev = config.get("dev_updates")
    stable_web = config.get("stable_web")
    trusted_keys = stable_web["keys"] if stable_web else dev["keys"] if dev else config.get("release_trusted_keys")
    trusted_keys, automatic_updates = stable_update_trust(config, trusted_keys)
    trust = quote_yaml(json.dumps(trusted_keys) if trusted_keys else "")
    dev_env = ""
    dev_mount = ""
    if config.get("upgrade_bundled_local") and not config.get("install_commit_id"):
        # The candidate image has not yet passed the installer commit checks.
        # Do not let its Host start an automatic web update during migration.
        dev_env = '\n      IR_APPLICATION_AUTO_UPDATE: "0"'
    elif official_stable_update_defaults(config) and (not automatic_updates or config.get("application_auto_update") is False):
        # A conflicting or full trust profile must not inherit the Host's
        # automatic-update default. Persist an installer opt-out as well.
        dev_env = '\n      IR_APPLICATION_AUTO_UPDATE: "0"'
    elif automatic_updates:
        # Compose also accepts an explicit operator opt-out through the shell or .env.
        dev_env = '\n      IR_APPLICATION_AUTO_UPDATE: "${IR_APPLICATION_AUTO_UPDATE:-1}"'
    if dev and not stable_web:
        dev_env = """
      IR_DEVELOPMENT_UPDATES: "1"
      IR_RELEASE_BUNDLE_DIR: /run/ir-dev-updates"""
        dev_mount = f"""
      - type: bind
        source: {quote_yaml(dev["directory"])}
        target: /run/ir-dev-updates
        read_only: true
        bind:
          create_host_path: false"""
    elif stable_web and release.get("development_branch"):
        dev_env = """
      IR_DEVELOPMENT_UPDATES: "0"
      IR_RELEASE_BUNDLE_DIR: /run/ir-stable-0.2.0"""
        dev_mount = f"""
      - type: bind
        source: {quote_yaml(stable_web["directory"])}
        target: /run/ir-stable-0.2.0
        read_only: true
        bind:
          create_host_path: false"""
    version = quote_yaml(release["version"])
    commit = quote_yaml(release["commit"])
    build_time = quote_yaml(release["build_time"])
    channel = quote_yaml(release["channel"])
    source = quote_yaml(release.get("source", REPOSITORY_SOURCE))
    tag = quote_yaml(release["tag"])
    image = quote_yaml(config["image"])
    architecture = config["architecture"]
    port = str(config["port"])
    https_port = str(config.get("https_port", CONTAINER_HTTPS_PORT))
    bind = config.get("bind", "127.0.0.1")
    bind_yaml = quote_yaml(bind)
    bundle_upgrade_from = config.get("bundle_upgrade_from")
    transition_env = ""
    if isinstance(bundle_upgrade_from, dict):
        transition_version = bundle_upgrade_from.get("version")
        transition_commit = bundle_upgrade_from.get("commit")
        if isinstance(transition_version, str) and isinstance(transition_commit, str):
            transition_env = (
                f'      IR_IMAGE_BUNDLE_UPGRADE_FROM_VERSION: {quote_yaml(transition_version)}\n'
                f'      IR_IMAGE_BUNDLE_UPGRADE_FROM_COMMIT: {quote_yaml(transition_commit)}\n'
            )
            if config.get("upgrade_bundled_local"):
                transition_env += '      IR_UPGRADE_BUNDLED_LOCAL: "1"\n'
                if install_id := config.get("install_commit_id"):
                    if not isinstance(install_id, str) or not re.fullmatch(r"[0-9a-f]{32}", install_id):
                        raise InstallError("Invalid installer commit identity.")
                    transition_env += f'      IR_INSTALL_COMMIT_ID: "{install_id}"\n'
    identity_env = ""
    network = config.get("identity_network")
    if network:
        witnesses = json.dumps({"threshold": network["threshold"], "witnesses": network["witnesses"]}, separators=(",", ":"))
        identity_env = f'      IR_DISCOVERY_PROVIDERS: {quote_yaml(",".join(network["discovery"]))}\n'
        identity_env += f'      IR_IDENTITY_WITNESS_CONFIG: {quote_yaml(witnesses)}'
    peer_ice = config.get("peer_ice") or {}
    peer_ice_env = ""
    peer_secret_mount = ""
    if peer_ice.get("stun_urls"):
        peer_ice_env += f'      IR_PEER_STUN_URLS: {quote_yaml(",".join(peer_ice["stun_urls"]))}\n'
    if peer_ice.get("turn_urls"):
        peer_ice_env += f'      IR_PEER_TURN_URLS: {quote_yaml(",".join(peer_ice["turn_urls"]))}\n'
        peer_ice_env += f'      IR_PEER_TURN_SHARED_SECRET_FILE: {quote_yaml(CONTAINER_TURN_SECRET_FILE)}\n'
        if peer_ice.get("credential_ttl"):
            peer_ice_env += f'      IR_PEER_TURN_CREDENTIAL_TTL: {quote_yaml(peer_ice["credential_ttl"])}\n'
        if peer_ice.get("relay_only"):
            peer_ice_env += '      IR_PEER_ICE_RELAY_ONLY: "true"\n'
        peer_secret_mount = f'''      - type: bind
        source: {quote_yaml(peer_ice["turn_secret_file"])}
        target: {quote_yaml(CONTAINER_TURN_SECRET_FILE)}
        read_only: true
        bind:
          create_host_path: false
'''
    return f'''name: {COMPOSE_PROJECT}
services:
  archiver:
    image: {image}
    platform: linux/{architecture}
    build:
      context: {source_dir}
      dockerfile: Dockerfile
      args:
        VERSION: {version}
        COMMIT: {commit}
        BUILD_TIME: {build_time}
        RELEASE_CHANNEL: {channel}
      labels:
        org.opencontainers.image.source: {source}
        org.opencontainers.image.version: {version}
        org.opencontainers.image.revision: {commit}
        org.opencontainers.image.created: {build_time}
        com.integrated-recorder.release-channel: {channel}
        com.integrated-recorder.release-tag: {tag}
    user: "{CONTAINER_UID}:{CONTAINER_GID}"
    init: true
    restart: unless-stopped
    stop_grace_period: 60s
    ports:
      - target: {CONTAINER_HTTP_PORT}
        published: "{port}"
        host_ip: {bind_yaml}
        protocol: tcp
      - target: {CONTAINER_HTTPS_PORT}
        published: "{https_port}"
        host_ip: {bind_yaml}
        protocol: tcp
    environment:
      ADDR: ":{CONTAINER_HTTP_PORT}"
      IR_HTTP_PUBLIC_PORT: "{port}"
      IR_HTTPS_LISTEN_ADDR: ":{CONTAINER_HTTPS_PORT}"
      IR_HTTPS_PUBLIC_PORT: "{https_port}"
      COOKIE_SECURE: "0"
      DATA_DIR: /data
      ADAPTER_DIR: /external-adapters
      IR_ALLOW_OPERATOR_PLUGINS: "0"
      IR_PLUGIN_REGISTRY_URL: https://integrated-recorder.github.io/plugin-registry/catalog-v3.json
      IR_RELEASE_TRUSTED_KEYS_JSON: {trust}{dev_env}
{transition_env.rstrip()}
{identity_env}
{peer_ice_env.rstrip()}
    volumes:
      - type: volume
        source: application-state
        target: /data
{archive_mount("/data/recordings", str(config["recordings_dir"]), volume)}{dev_mount}
{peer_secret_mount.rstrip()}
    labels:
      org.opencontainers.image.source: https://github.com/{REPOSITORY}
      org.opencontainers.image.version: {version}
      org.opencontainers.image.revision: {commit}
      org.opencontainers.image.created: {build_time}
      com.integrated-recorder.release-channel: {channel}
      com.integrated-recorder.release-tag: {quote_yaml(release["tag"])}
    healthcheck:
      test: ["CMD-SHELL", "wget -q -O - http://127.0.0.1:{CONTAINER_HTTP_PORT}/healthz >/dev/null"]
      interval: 10s
      timeout: 5s
      retries: 12
      start_period: 1860s
volumes:
  application-state:
    name: {STATE_VOLUME}
{external_archive(volume)}'''

def validate_setup_status(status: dict[str, Any], release: dict[str, Any]) -> None:
    if status.get("auth_disabled") is not False:
        raise InstallError("Runtime Host did not confirm that production authentication is enabled.")
    if status.get("version") != release["version"] or status.get("release_channel") != release["channel"]:
        raise InstallError("Runtime Host setup status does not match the selected image build identity.")
    if status.get("state") not in ("uninitialized", "setup_in_progress", "ready"):
        raise InstallError("Runtime Host is not ready for setup or normal use; inspect its local container logs.")
    if status.get("state") == "uninitialized" and status.get("administrator_configured"):
        raise InstallError("Runtime Host setup state is inconsistent; the installation was not accepted.")


def classify_active_generation(snapshot: Any, release: dict[str, Any]) -> str:
    """Classify whether candidate app state durably activated before rollback.

    Unknown or malformed state is not safe evidence for restoring an older
    image. The caller keeps the pending candidate so the operator can retry or
    inspect it without pairing an old Host binary with a new active generation.
    """
    if not isinstance(snapshot, dict):
        return "unknown"
    active_id = snapshot.get("active_generation_id")
    generations = snapshot.get("generations")
    if not isinstance(active_id, str) or not isinstance(generations, dict):
        return "unknown"
    active = generations.get(active_id)
    if not isinstance(active, dict) or active.get("state") != "active":
        return "unknown"
    if active.get("version") == release.get("version") and str(active.get("commit", "")).lower() == str(release.get("commit", "")).lower():
        return "committed"
    return "uncommitted"


def confirm_install_commit(container: str, install_id: str) -> None:
    """Release the verified container's update workers without recreating it."""
    if not re.fullmatch(r"[0-9a-f]{32}", install_id):
        raise InstallError("Invalid installer commit identity.")
    try:
        run(["docker", "exec", container, "/bin/sh", "-eu", "-c",
             'test "$IR_INSTALL_COMMIT_ID" = "$1"\n'
             'cd /data/runtime/state\n'
             'umask 077\n'
             'tmp=$(mktemp .install-commit.XXXXXXXX)\n'
             'printf "%s" "$1" > "$tmp"\n'
             'mv -f "$tmp" install-commit', "ir-install", install_id])
    except InstallError as exc:
        # Application state is committed. Never roll it back or restart a
        # container that may already have accepted a recording.
        raise InstallError(
            "Upgrade committed, automatic updates deferred. Recreate the container from the "
            "saved compose.yaml when no recordings are running to resume automatic updates."
        ) from exc


def candidate_generation_state(compose_file: Path, release: dict[str, Any]) -> str:
    """Read the candidate's durable generation registry without changing it."""
    try:
        result = run(compose_command(
            compose_file, "run", "--rm", "--no-deps", "--entrypoint", "/bin/cat",
            "archiver", "/data/runtime/state/generations.json",
        ), check=False)
    except InstallError:
        return "unknown"
    raw = result.stdout or ""
    if result.returncode != 0 or len(raw.encode("utf-8", errors="replace")) > (1 << 20):
        return "unknown"
    try:
        snapshot = json.loads(raw)
    except json.JSONDecodeError:
        return "unknown"
    return classify_active_generation(snapshot, release)


def previous_image_bundle_identity(deployment: dict[str, Any] | None) -> dict[str, str] | None:
    """Return the exact previous installer-built image identity, if provable."""
    if not isinstance(deployment, dict) or deployment.get("repository") != REPOSITORY:
        return None
    release = deployment.get("release")
    if not isinstance(release, dict):
        return None
    version, commit = release.get("version"), release.get("commit")
    image = deployment.get("image")
    if (
        not isinstance(version, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.+_-]{0,127}", version)
        or not isinstance(commit, str) or not COMMIT_SHA.fullmatch(commit)
        or image != f"localhost/integrated-recorder-core:{commit}"
        or not isinstance(deployment.get("source_dir"), str) or not deployment.get("source_dir")
    ):
        return None
    return {"version": version, "commit": commit.lower()}


def prepared_stable_web(root: Path, current: dict[str, Any] | None) -> dict[str, Any] | None:
    """Recover only the exact, checksum-pinned 0.2.0 bridge configuration."""
    backup = root / "compose.before-stable-0.2.0.yaml"
    if not backup.exists():
        return (current or {}).get("stable_web")
    if current and current.get("stable_web"):
        return current["stable_web"]
    if not current or not current["release"].get("development_branch") or backup.is_symlink():
        raise InstallError("Unexpected stable web transition; installation was left untouched.")
    spec = importlib.util.spec_from_file_location("ir_stable_bridge", Path(__file__).with_name("prepare-stable-web.py"))
    if not spec or not spec.loader:
        raise InstallError("Cannot verify the stable web transition.")
    bridge = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(bridge)
    bundle_path = root / ("web-release-" + bridge.VERSION)
    if not bundle_path.is_dir() or bundle_path.is_symlink():
        raise InstallError("Missing prepared stable web bundle.")
    try:
        bundle, key = bridge.prepare_bundle(root, current["architecture"], GitHub())
        original = backup.read_text()
        actual = (root / "compose.yaml").read_text()
        if actual != bridge.configure(original, current, bundle, key):
            raise InstallError("Prepared Compose differs from the verified stable web bridge.")
    except RuntimeError as exc:
        raise InstallError(str(exc)) from exc
    keys = list((current.get("dev_updates") or {}).get("keys", []))
    return {"directory": str(bundle), "keys": keys + [key]}


def check_live_release_trust(container: str, deployment: dict[str, Any]) -> None:
    """Do not discard an override or elevate it to a trust root on upgrade."""
    # Filter inside Docker. Other environment variables may contain secrets.
    template = ('{{range .Config.Env}}{{if eq (index (split . "=") 0) "IR_RELEASE_TRUSTED_KEYS_JSON"}}'
                '{{println (json .)}}{{end}}{{end}}')
    raw = run(["docker", "inspect", "--format", template, container]).stdout.strip()
    if not raw:
        return
    try:
        entry = json.loads(raw)
        if not isinstance(entry, str) or not entry.startswith("IR_RELEASE_TRUSTED_KEYS_JSON="):
            raise ValueError
        value = entry.partition("=")[2].strip()
        if not value:
            return
        keys = json.loads(value)
        if not isinstance(keys, list) or not 1 <= len(keys) <= 16:
            raise ValueError
    except ValueError:
        raise InstallError("Cannot verify the running Host's release trust settings. No image was changed.") from None
    known = [{"key_id": OFFICIAL_RELEASE_KEY_ID, "public_key_base64": OFFICIAL_RELEASE_PUBLIC_KEY}]
    for group in (deployment.get("release_trusted_keys"), (deployment.get("dev_updates") or {}).get("keys"),
                  (deployment.get("stable_web") or {}).get("keys")):
        if isinstance(group, list):
            known.extend(group)
    if any(key not in known for key in keys):
        raise InstallError(
            "Live release trust differs from installation metadata. Verify the overridden public keys "
            "and record them in deployment.json release_trusted_keys before retrying. No image was changed."
        )


def live_rollback_image(root: Path, current: dict[str, Any] | None, pending: dict[str, Any] | None = None,
                        expected_id: str | None = None) -> str | None:
    """Capture the exact running image before a build can move its tag."""
    if not current:
        return None
    ids = run(["docker", "ps", "-aq", "--no-trunc", "--filter",
               f"label=com.docker.compose.project={COMPOSE_PROJECT}", "--filter",
               "label=com.docker.compose.service=archiver", "--filter",
               "label=com.docker.compose.oneoff=False"]).stdout.split()
    if len(ids) != 1:
        raise InstallError("Expected exactly one existing Recorder container; no image was changed.")
    def inspect(field):
        return json.loads(run(["docker", "inspect", "--format", "{{json " + field + "}}", ids[0]]).stdout)
    image_id = inspect(".Image")
    configured = inspect(".Config.Image")
    saved = (pending or {}).get("rollback_image_id")
    candidate_id = (pending or {}).get("candidate_image_id")
    if (isinstance(saved, str) and re.fullmatch(r"sha256:[0-9a-f]{64}", saved)
            and (image_id == saved and configured in (current.get("image"), saved)
                 or image_id == candidate_id and configured in (pending.get("image"), candidate_id))):
        check_live_release_trust(ids[0], pending if image_id == candidate_id else current)
        if run(["docker", "image", "inspect", "--format", "{{.Id}}", saved]).stdout.strip() != saved:
            raise InstallError("The saved rollback image is missing; preserve the pending deployment.")
        if expected_id and expected_id != saved:
            raise InstallError("The saved rollback image differs from --expected-running-image-id.")
        return saved
    if not isinstance(image_id, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", image_id) or configured != current.get("image"):
        raise InstallError("Live container image differs from deployment metadata; no image was changed.")
    check_live_release_trust(ids[0], current)
    tagged_id = run(["docker", "image", "inspect", "--format", "{{.Id}}", configured]).stdout.strip()
    if expected_id:
        if image_id != expected_id:
            raise InstallError("The live image differs from --expected-running-image-id.")
        verify_image_labels(image_id, current["release"])
        verify_image_binaries(image_id, current["release"])
        return image_id
    if tagged_id != image_id:
        raise InstallError("The live image tag has moved. Preserve the running container. After reviewing its image, retry the official upgrade with --expected-running-image-id and the full live sha256 ID.")
    return image_id


def permission_failure_message(path: Path) -> str:
    quoted = shlex_quote(str(path))
    return (
        f"The recording directory is not writable by container UID:GID {CONTAINER_UID}:{CONTAINER_GID}. "
        f"The installer did not change its contents. For a dedicated empty directory, set only its owner with:\n"
        f"  sudo chown {CONTAINER_UID}:{CONTAINER_GID} -- {quoted}\n"
        "For NFS with root-squash, set numeric ownership/ACLs on the NFS server instead. "
        "Then rerun the installer; it validates create, read, rename, and delete as the application user."
    )


def shlex_quote(value: str) -> str:
    return "'" + value.replace("'", "'\\''") + "'"


def binary_embeds_identity(binary_path: Path, release: dict[str, Any]) -> list[str]:
    expected = (release["version"], release["commit"], release["build_time"], release["channel"])
    if not binary_path.is_file() or binary_path.stat().st_size == 0:
        return list(expected)
    with binary_path.open("rb") as stream:
        with mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_READ) as content:
            return [value for value in expected if content.find(value.encode("utf-8")) < 0]


def atomic_write(path: Path, content: bytes, mode: int = 0o600) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        os.fchmod(fd, mode)
        with os.fdopen(fd, "wb") as output:
            output.write(content)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temp_name, path)
    except BaseException:
        try:
            os.unlink(temp_name)
        except FileNotFoundError:
            pass
        raise


class GitHub:
    def __init__(self) -> None:
        # Respect the operator's ordinary HTTPS proxy configuration for GitHub.
        self.opener = urllib.request.build_opener()
        self.api_token = os.environ.get("IR_INSTALL_GITHUB_API_TOKEN", "")
        # RFC 6750 b64token. GitHub tokens are opaque, not identifiers.
        if self.api_token and not re.fullmatch(r"[A-Za-z0-9._~+/-]+=*", self.api_token):
            raise InstallError("IR_INSTALL_GITHUB_API_TOKEN has an invalid format.")
        # A credentialed API request must never follow a redirect to a release
        # asset host. Release downloads continue to use the anonymous opener.
        self.api_opener = (
            urllib.request.build_opener(_NoRedirectHandler()) if self.api_token else self.opener
        )

    def read(self, url: str, accept: str = "application/vnd.github+json", limit: int = 2 * 1024 * 1024) -> bytes:
        headers = {"Accept": accept, "User-Agent": "integrated-recorder-installer/1"}
        credentialed_api = bool(self.api_token) and is_official_repository_api_url(url)
        if credentialed_api:
            headers["Authorization"] = f"Bearer {self.api_token}"
        request = urllib.request.Request(url, headers=headers)
        try:
            opener = self.api_opener if credentialed_api else self.opener
            with opener.open(request, timeout=25) as response:
                data = response.read(limit + 1)
        except urllib.error.HTTPError as exc:
            code = exc.code
            raise InstallError(f"Official GitHub request failed with HTTP {code}.") from None
        except (urllib.error.URLError, TimeoutError, OSError):
            raise InstallError("Could not reach the official GitHub repository over HTTPS.") from None
        if len(data) > limit:
            raise InstallError("Official GitHub response exceeded the installer size limit.")
        return data

    def json(self, path: str) -> Any:
        try:
            return json.loads(self.read(API_ROOT + path).decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise InstallError("Official GitHub returned invalid release metadata.") from None

    def releases(self) -> list[dict[str, Any]]:
        found: list[dict[str, Any]] = []
        for page in range(1, 21):
            page_items = self.json(f"/releases?per_page=100&page={page}")
            if not isinstance(page_items, list):
                raise InstallError("Official GitHub release listing has an unexpected format.")
            found.extend(item for item in page_items if isinstance(item, dict))
            if len(page_items) < 100:
                return found
        raise InstallError("Official GitHub has too many releases for bounded selection.")

    def resolve_tag(self, tag: str) -> str:
        encoded = urllib.parse.quote(tag, safe="")
        ref = self.json(f"/git/ref/tags/{encoded}")
        obj = ref.get("object", {})
        for _ in range(5):
            kind = obj.get("type")
            sha = obj.get("sha")
            if not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{40}", sha):
                break
            if kind == "commit":
                return sha
            if kind != "tag":
                break
            tag_object = self.json(f"/git/tags/{sha}")
            obj = tag_object.get("object", {})
        raise InstallError("The selected GitHub tag does not resolve to a commit.")

    def commit_timestamp(self, sha: str) -> str:
        commit = self.json(f"/commits/{sha}")
        value = commit.get("commit", {}).get("committer", {}).get("date")
        if not isinstance(value, str):
            raise InstallError("The selected release commit has no committer timestamp.")
        parse_timestamp(value)
        return value

    def manifest(self, release: dict[str, Any], architecture: str, commit: str, commit_timestamp: str) -> dict[str, Any]:
        name = f"release-linux-{architecture}.json"
        assets = {asset.get("name"): asset for asset in release.get("assets", []) if isinstance(asset, dict)}
        signature_name = name + ".sig"
        if name not in assets or signature_name not in assets:
            raise InstallError(f"Published release is missing {name} or its signature asset.")
        url = assets[name].get("browser_download_url")
        if not isinstance(url, str) or not url.startswith("https://github.com/integrated-recorder/core/releases/download/"):
            raise InstallError("The official release manifest asset URL is invalid.")
        return validate_manifest(
            self.read(url, accept="application/octet-stream", limit=256 * 1024),
            release,
            commit,
            architecture,
            commit_timestamp,
        )


def is_official_repository_api_url(url: str) -> bool:
    try:
        parsed = urllib.parse.urlsplit(url)
        port = parsed.port
        decoded_path = urllib.parse.unquote(parsed.path, errors="strict")
    except (TypeError, ValueError):
        return False
    path_parts = decoded_path.split("/")
    path_prefix = ["", "repos", "integrated-recorder", "core"]
    return (
        parsed.scheme == "https"
        and parsed.hostname == "api.github.com"
        and port in (None, 443)
        and parsed.username is None
        and parsed.password is None
        and path_parts[:4] == path_prefix
        and all(part not in (".", "..") for part in path_parts)
        and "\\" not in decoded_path
        and urllib.parse.quote(decoded_path, safe="/-._~") == parsed.path
    )


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def run(args: list[str], *, capture: bool = True, check: bool = True, input_text: str | None = None) -> subprocess.CompletedProcess[str]:
    try:
        completed = subprocess.run(
            args,
            env={k: v for k, v in os.environ.items() if k != "IR_INSTALL_GITHUB_API_TOKEN"},
            check=False,
            text=True,
            stdout=subprocess.PIPE if capture else None,
            stderr=subprocess.PIPE if capture else None,
            input=input_text,
        )
    except FileNotFoundError:
        raise InstallError(f"Required command is unavailable: {args[0]}") from None
    if check and completed.returncode != 0:
        detail = (completed.stderr or completed.stdout or "").strip()
        if len(detail) > 600:
            detail = detail[-600:]
        message = f"Command failed: {args[0]} (exit {completed.returncode})."
        if detail:
            message += f"\n{detail}"
        raise InstallError(message)
    return completed


def git_output(source: Path, *args: str) -> str:
    return run(["git", "-C", str(source), *args]).stdout.strip()


def development_pin(commit: str) -> str:
    if not COMMIT_SHA.fullmatch(commit):
        raise InstallError("--dev-commit requires a full lowercase 40-digit Git SHA.")
    # Local deployment identifier only. Never resolve this as a published tag.
    return DEV_PREFIX + commit


def development_source(install_dir: Path, commit: str) -> tuple[Path, str]:
    """Fetch only official branch history and detach at the explicitly chosen SHA."""
    development_pin(commit)
    target = install_dir / ("dev-" + commit)
    with tempfile.TemporaryDirectory(dir=install_dir) as tmp:
        cached = target.exists()
        source = target if cached else Path(tmp) / "checkout"
        if not cached:
            run(["git", "clone", "--no-checkout", "--filter=blob:none", "--single-branch",
                 "--no-tags", "--branch", DEV_BRANCH, REPOSITORY_URL, str(source)])
        if (source.is_symlink() or not (source / ".git").is_dir()
                or git_output(source, "remote", "get-url", "origin") != REPOSITORY_URL):
            raise InstallError("Unexpected development checkout origin.")
        for base, tip in ((DEV_BASE, commit), (commit, f"refs/remotes/origin/{DEV_BRANCH}")):
            if run(["git", "-C", str(source), "merge-base", "--is-ancestor", base, tip], check=False).returncode:
                raise InstallError("Development SHA must be on the official v0.2 branch at or after its acceptance baseline.")
        if not cached:
            git_output(source, "checkout", "--detach", commit)
        if (git_output(source, "rev-parse", "HEAD") != commit
                or git_output(source, "status", "--porcelain", "--ignored", "--untracked-files=all")):
            raise InstallError("Development checkout changed; refusing to build.")
        timestamp = git_output(source, "show", "-s", "--format=%cI", commit)
        parse_timestamp(timestamp)
        if not cached:
            os.replace(source, target)
    return target, timestamp


def prepare_source(install_dir: Path, release: dict[str, Any], commit: str, api: GitHub) -> tuple[Path, str]:
    source_dir = install_dir / "source" / commit
    if source_dir.exists():
        if not (source_dir / ".git").exists():
            raise InstallError(f"The pinned source path exists but is not a Git checkout: {source_dir}")
        actual = git_output(source_dir, "rev-parse", "HEAD")
        dirty = git_output(source_dir, "status", "--porcelain", "--untracked-files=all")
        if actual != commit or dirty:
            raise InstallError("The cached release source was modified; it was preserved and will not be built.")
        local_tag = run(["git", "-C", str(source_dir), "rev-parse", f"{release['tag']}^{{commit}}"], check=False).stdout.strip()
        if local_tag and local_tag != commit:
            raise InstallError("The cached release tag resolves to a different commit.")
    else:
        parent = source_dir.parent
        parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        temp = Path(tempfile.mkdtemp(prefix=f".{commit}.", dir=parent))
        shutil.rmtree(temp)
        try:
            run(["git", "init", "--quiet", str(temp)])
            run(["git", "-C", str(temp), "remote", "add", "origin", REPOSITORY_URL])
            refspec = f"refs/tags/{release['tag']}:refs/tags/{release['tag']}"
            run(["git", "-C", str(temp), "fetch", "--depth=1", "origin", refspec], capture=False)
            actual = git_output(temp, "rev-parse", f"{release['tag']}^{{commit}}")
            if actual != commit:
                raise InstallError("The fetched official tag does not resolve to the verified GitHub commit.")
            run(["git", "-C", str(temp), "checkout", "--quiet", "--detach", commit])
            if git_output(temp, "status", "--porcelain", "--untracked-files=all"):
                raise InstallError("The freshly fetched release source is not clean.")
            os.replace(temp, source_dir)
        except BaseException:
            shutil.rmtree(temp, ignore_errors=True)
            raise
    local_commit = git_output(source_dir, "rev-parse", "HEAD")
    if local_commit != commit:
        raise InstallError("The application source checkout does not match the selected release commit.")
    timestamp = git_output(source_dir, "show", "-s", "--format=%cI", commit)
    if not timestamp:
        timestamp = api.commit_timestamp(commit)
    parse_timestamp(timestamp)
    return source_dir, timestamp


def check_compose_version() -> None:
    output = run(["docker", "compose", "version", "--short"]).stdout.strip()
    match = re.search(r"v?(\d+)\.(\d+)(?:\.(\d+))?", output)
    if not match or (int(match.group(1)), int(match.group(2))) < (2, 20):
        raise InstallError("Docker Compose v2.20 or newer is required for safe nested bind-mount validation.")


def docker_preflight() -> str:
    check_compose_version()
    context_data = run(["docker", "context", "inspect"]).stdout
    try:
        contexts = json.loads(context_data)
        host = contexts[0]["Endpoints"]["docker"]["Host"]
    except (json.JSONDecodeError, IndexError, KeyError, TypeError):
        raise InstallError("Could not determine the active Docker context safely.") from None
    if not isinstance(host, str) or host.startswith(("tcp://", "ssh://")):
        raise InstallError("The active Docker context is remote. Use a local Docker Engine so the recording path refers to this host.")
    if not host.startswith(("unix://", "npipe://")):
        raise InstallError("The active Docker context is not a supported local socket context.")
    platform = run(["docker", "info", "--format", "{{.OSType}}/{{.Architecture}}"]).stdout.strip()
    return docker_architecture(platform)


def ensure_install_dir(path: Path, has_marker: bool) -> None:
    try:
        if path.exists() and not path.is_dir():
            raise InstallError("Installation directory exists but is not a directory.")
        if path.exists() and not has_marker and any(path.iterdir()):
            raise InstallError("Installation directory is nonempty but has no Integrated Recorder metadata; it was left untouched.")
        path.mkdir(parents=True, exist_ok=True, mode=0o700)
        info = path.stat()
        if info.st_uid != os.getuid():
            raise InstallError("Installation directory must be owned by the current user; existing data was left untouched.")
        if stat.S_IMODE(info.st_mode) & 0o077:
            os.chmod(path, 0o700)
    except InstallError:
        raise
    except OSError:
        raise InstallError("Installation directory must be private and writable by the current user.") from None


def load_metadata(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        raise InstallError(f"Installation metadata is unreadable or malformed: {path}") from None
    if not isinstance(value, dict) or value.get("schema_version") != 1 or not isinstance(value.get("release"), dict):
        raise InstallError("Installation metadata version is unsupported; existing data was left untouched.")
    if "compose_started" in value and not isinstance(value["compose_started"], bool):
        raise InstallError("Invalid Compose startup marker; existing data was left untouched.")
    release = value["release"]
    try:
        validate_release_tag(release["tag"])
        if release["version"] != release["tag"][1:] or not COMMIT_SHA.fullmatch(release["commit"]):
            raise ValueError
        if release["tag"].startswith(DEV_PREFIX) or "development_branch" in release:
            if (release.get("development_branch") != DEV_BRANCH
                    or release["tag"] != development_pin(release["commit"])
                    or release.get("source") != REPOSITORY_SOURCE
                    or release["channel"] != "prerelease"
                    or release.get("manifest_identity_checked") is not False
                    or release.get("manifest_signature_independently_verified") is not False):
                raise ValueError
        if release["channel"] not in ("stable", "prerelease"):
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise InstallError("Installation metadata has an invalid pinned release identity.") from None
    return value


def docker_existing_installation() -> str | None:
    project_ids = run([
        "docker", "ps", "-aq", "--filter", f"label=com.docker.compose.project={COMPOSE_PROJECT}"
    ]).stdout.split()
    if project_ids:
        return f"Compose project {COMPOSE_PROJECT} already contains container {project_ids[0][:12]}"
    ids = run(["docker", "ps", "-aq", "--filter", "label=com.docker.compose.service=archiver"]).stdout.split()
    for container_id in ids:
        inspect = run(["docker", "inspect", container_id]).stdout
        try:
            item = json.loads(inspect)[0]
            config = item.get("Config", {})
            labels = config.get("Labels") or {}
            entrypoint = config.get("Entrypoint") or []
            if labels.get("org.opencontainers.image.source") == f"https://github.com/{REPOSITORY}" or (
                entrypoint and entrypoint[0] == "/usr/local/bin/runtime-host"
            ):
                project = labels.get("com.docker.compose.project", "unknown")
                return f"container {container_id[:12]} (Compose project {project})"
        except (json.JSONDecodeError, IndexError, TypeError):
            continue
    volumes = run(["docker", "volume", "ls", "--format", "{{.Name}}"]).stdout.splitlines()
    protected = [
        name for name in volumes
        if name == STATE_VOLUME or re.fullmatch(r"(?:core|integrated-recorder)_recording-data", name)
    ]
    if protected:
        return f"existing data volume {protected[0]}"
    networks = run(["docker", "network", "ls", "--format", "{{.Name}}"])
    if f"{COMPOSE_PROJECT}_default" in networks.stdout.splitlines():
        return f"existing Compose network {COMPOSE_PROJECT}_default"
    return None


def verify_existing_state_volume(required: bool) -> None:
    if not required:
        return
    result = run(
        ["docker", "volume", "inspect", "--format={{.Name}}", STATE_VOLUME],
        check=False,
    )
    if result.returncode != 0 or result.stdout.strip() != STATE_VOLUME:
        raise InstallError(
            f"The existing installation state volume {STATE_VOLUME} is missing or unreadable; "
            "refusing to create an empty replacement. Restore or inspect the volume before retrying."
        )


def ensure_archive_dir(path: Path) -> bool:
    created = not path.exists()
    try:
        if created:
            path.mkdir(parents=True, mode=0o750)
        if not path.is_dir():
            raise InstallError(f"Recording path is not a directory: {path}. Choose a dedicated directory with --recordings-dir.")
        return created
    except InstallError:
        raise
    except OSError as exc:
        raise InstallError(
            f"Cannot create recording directory {path} ({exc.strerror or 'permission denied'}). "
            "Choose an absolute directory on the Docker host and check its parent directory permissions."
        ) from None


def render_permission_probe(image: str, path: Path, uid: int, gid: int, volume: str | None = None) -> str:
    return f'''services:
  probe:
    image: {quote_yaml(image)}
    user: "{uid}:{gid}"
    network_mode: none
    volumes:
{archive_mount("/recordings", str(path), volume)}
{"volumes:" if volume else ""}
{external_archive(volume)}'''


def probe_archive_permissions(image: str, path: Path, created: bool, volume: str | None = None) -> None:
    probe = (
        "set -eu; p=/recordings/.ir-install-probe-" + os.urandom(12).hex() + "; q=$p.renamed; "
        "trap 'rm -f \"$p\" \"$q\"' EXIT HUP INT TERM; "
        "printf probe > \"$p\"; test \"$(cat \"$p\")\" = probe; "
        "mv \"$p\" \"$q\"; test -f \"$q\"; rm \"$q\"; trap - EXIT HUP INT TERM"
    )
    project = f"ir-permission-probe-{os.getpid()}-{os.urandom(4).hex()}"
    with tempfile.TemporaryDirectory(prefix="integrated-recorder-permission-probe-") as temp_dir:
        compose_file = Path(temp_dir) / "compose.yaml"

        def run_probe(uid: int, gid: int, command: str) -> subprocess.CompletedProcess[str]:
            atomic_write(compose_file, render_permission_probe(image, path, uid, gid, volume).encode("utf-8"), 0o600)
            return run(
                ["docker", "compose", "--project-name", project, "--file", str(compose_file),
                 "run", "--rm", "--no-deps", "--entrypoint", "/bin/sh", "probe", "-ec", command],
                check=False,
            )

        checked = run_probe(CONTAINER_UID, CONTAINER_GID, probe)
        if checked.returncode == 0:
            return
        # Ownership changes are limited to a directory this invocation made.
        # Existing directories, including empty ones, retain their metadata.
        if created and not volume:
            chown = run_probe(0, 0, f"chown {CONTAINER_UID}:{CONTAINER_GID} /recordings")
            if chown.returncode == 0:
                checked = run_probe(CONTAINER_UID, CONTAINER_GID, probe)
                if checked.returncode == 0:
                    return
    if volume:
        raise InstallError("Archive volume access failed. Check NFS permissions for UID/GID 10001.")
    raise InstallError(permission_failure_message(path))


def verify_image_binaries(image: str, release: dict[str, Any]) -> None:
    with tempfile.TemporaryDirectory(prefix="integrated-recorder-image-check-") as output_dir:
        output = Path(output_dir)
        copy_script = (
            "set -eu; mkdir -p /tmp/ir-build-identity; "
            "cp /usr/local/bin/runtime-host /tmp/ir-build-identity/runtime-host; "
            "cp /opt/integrated-recorder/initial/control-plane /tmp/ir-build-identity/control-plane; "
            "cp /opt/integrated-recorder/initial/recorder-engine /tmp/ir-build-identity/recorder-engine; "
            "cp /adapters/integrated-recorder-adapter-hls /tmp/ir-build-identity/adapter-runtime; "
            "cp /usr/local/lib/integrated-recorder/plugins/storage.local /tmp/ir-build-identity/storage.local; "
        )
        container_id = run(
            ["docker", "create", "--network", "none", "--user", "0:0",
             "--entrypoint", "/bin/sh", image, "-ec", copy_script]
        ).stdout.strip()
        if not container_id:
            raise InstallError("Docker could not create the isolated image identity inspection container.")
        try:
            run(["docker", "start", "--attach", container_id])
            for name in ("runtime-host", "control-plane", "recorder-engine", "adapter-runtime", "storage.local"):
                run(["docker", "cp", f"{container_id}:/tmp/ir-build-identity/{name}", str(output / name)])
        finally:
            run(["docker", "rm", "--force", container_id], check=False)
        for name in ("runtime-host", "control-plane", "recorder-engine", "adapter-runtime", "storage.local"):
            if not (output / name).is_file() or (output / name).stat().st_size == 0:
                raise InstallError(f"Built image is missing its required {name} executable.")
        # Runtime Host and Control Plane expose the selected application build
        # identity. The separate Engine executable does not expose buildinfo.
        for name in ("runtime-host", "control-plane"):
            missing = binary_embeds_identity(output / name, release)
            if missing:
                fields = ", ".join(missing)
                raise InstallError(f"Built {name} binary does not contain the selected non-development identity fields: {fields}.")


def verify_image_labels(image: str, release: dict[str, Any]) -> None:
    output = run(["docker", "image", "inspect", "--format={{json .Config.Labels}}", image]).stdout.strip()
    try:
        labels = json.loads(output)
    except json.JSONDecodeError:
        raise InstallError("Docker image does not expose readable build-identity labels.") from None
    expected = {
        "org.opencontainers.image.source": release.get("source", REPOSITORY_SOURCE),
        "org.opencontainers.image.version": release["version"],
        "org.opencontainers.image.revision": release["commit"],
        "org.opencontainers.image.created": release["build_time"],
        "com.integrated-recorder.release-channel": release["channel"],
        "com.integrated-recorder.release-tag": release["tag"],
    }
    if not isinstance(labels, dict) or any(labels.get(key) != value for key, value in expected.items()):
        raise InstallError("Docker image labels do not match the selected release identity.")


def compose_command(compose_file: Path, *args: str) -> list[str]:
    return ["docker", "compose", "--project-name", COMPOSE_PROJECT, "--file", str(compose_file), *args]


def verify_peer_ice_secret_access(compose_file: Path, deployment: dict[str, Any]) -> None:
    peer_ice = deployment.get("peer_ice") or {}
    if not peer_ice.get("turn_urls"):
        return
    result = run(compose_command(
        compose_file, "run", "--rm", "--no-deps", "-T", "--entrypoint",
        "/opt/integrated-recorder/initial/control-plane", "archiver", "--check-peer-turn",
    ), check=False)
    if result.returncode != 0 or result.stdout.strip() != "peer-turn-ok":
        raise InstallError(
            f"TURN configuration validation failed for container UID:GID {CONTAINER_UID}:{CONTAINER_GID}. "
            "Check candidate TURN support, URLs, and the private file ownership, mode and content, "
            "then rerun the same install command."
        )


def write_compose(path: Path, config: dict[str, Any]) -> None:
    atomic_write(path, render_compose(config).encode("utf-8"), 0o600)


def write_metadata(path: Path, metadata: dict[str, Any]) -> None:
    atomic_write(path, (json.dumps(metadata, indent=2, sort_keys=True) + "\n").encode("utf-8"), 0o600)
    # Persist the renamed marker before starting Compose or dropping pending.
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


class _RuntimeRedirect(InstallError):
    def __init__(self, location: str):
        super().__init__("Runtime Host requires HTTPS setup verification.")
        self.location = location


def _check_redirected_runtime(location: str, bind: str, port: int, compose_file: Path | None) -> dict[str, Any]:
    # Never dial the Location hostname. It is only a TLS/HTTP name, which must
    # match the running container's local policy. Connect to the published bind.
    try:
        target = urllib.parse.urlsplit(location)
        host = target.hostname
        if (target.scheme != "https" or not host or target.username is not None or
                (target.port if target.port is not None else 443) != port or
                target.path != "/api/setup/status" or target.query or target.fragment or
                not re.fullmatch(r"[a-zA-Z0-9.:-]{1,253}", host)):
            raise ValueError
    except ValueError:
        raise InstallError("Unexpected Runtime Host HTTPS redirect.") from None
    if compose_file is None:
        raise InstallError("Cannot verify HTTPS without the deployment Compose file.")
    trust = run(compose_command(compose_file, "exec", "-T", "archiver", "runtime-host",
                                "https-probe-trust", host), check=False)
    # Pre-v0.2 images know only the password recovery command. Keep their
    # existing PKI requirement; never trust a self-signed leaf from the network.
    legacy = trust.returncode == 2 and trust.stderr.strip().endswith(
        "runtime-host: supported command: reset-password <login>")
    if trust.returncode and not legacy:
        raise InstallError("The Runtime Host cannot confirm HTTPS probe trust. Check its HTTPS settings and image version.")
    try:
        if legacy or trust.stdout.strip() == "system-roots":
            context = ssl.create_default_context()
            leaf = None
        else:
            leaf = ssl.PEM_cert_to_DER_cert(trust.stdout)
            if hasattr(ssl, "VERIFY_X509_PARTIAL_CHAIN"):
                context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
                context.verify_flags |= ssl.VERIFY_X509_PARTIAL_CHAIN
            else:
                # Python 3.9 needs issuer roots for a non-self-signed leaf.
                # The exact leaf comparison still applies before sending HTTP.
                context = ssl.create_default_context()
            context.load_verify_locations(cadata=trust.stdout)

        def read(path, accept, limit):
            conn = http.client.HTTPConnection(host, port, timeout=5)
            conn.auto_open = False
            try:
                with socket.create_connection((runtime_probe_host(bind), port), timeout=5) as sock:
                    conn.sock = context.wrap_socket(sock, server_hostname=host)
                    if leaf is not None and conn.sock.getpeercert(binary_form=True) != leaf:
                        raise InstallError("Runtime HTTPS certificate does not match the installed certificate.")
                    conn.request("GET", path, headers={"Accept": accept, "Host": target.netloc})
                    with conn.getresponse() as response:
                        if response.status != 200 or response.headers.get_content_type() != accept:
                            raise InstallError("Unexpected Runtime Host HTTPS response.")
                        return response.read(limit)
            finally:
                conn.close()

        status = json.loads(read("/api/setup/status", "application/json", 64 * 1024))
        if not isinstance(status, dict) or b'id="root"' not in read("/setup", "text/html", 256 * 1024):
            raise InstallError("Invalid Runtime Host HTTPS setup or browser UI.")
        return status
    except (OSError, ValueError, http.client.HTTPException):
        raise InstallError("Runtime Host HTTPS certificate, setup status or UI verification failed.") from None


def get_setup_status(port: int, bind: str = "127.0.0.1") -> dict[str, Any]:
    url = runtime_probe_url(bind, port, "/api/setup/status")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirectHandler())
    try:
        with opener.open(url, timeout=5) as response:
            value = json.loads(response.read(64 * 1024).decode("utf-8"))
    except urllib.error.HTTPError as exc:
        if exc.code == 307:
            exc.close()
            raise _RuntimeRedirect(exc.headers.get("Location", "")) from None
        raise InstallError(f"Runtime Host setup-status endpoint returned HTTP {exc.code}.") from None
    except (urllib.error.URLError, TimeoutError, OSError, UnicodeDecodeError, json.JSONDecodeError):
        raise InstallError("Runtime Host did not return a valid setup-status response.") from None
    if not isinstance(value, dict):
        raise InstallError("Runtime Host setup-status response has an unexpected format.")
    return value


def verify_browser_ui(port: int, bind: str = "127.0.0.1") -> None:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirectHandler())
    request = urllib.request.Request(runtime_probe_url(bind, port, "/setup"), headers={"Accept": "text/html"})
    try:
        with opener.open(request, timeout=5) as response:
            body = response.read(256 * 1024)
            content_type = response.headers.get("Content-Type", "")
            if response.status != 200 or "text/html" not in content_type or b'id="root"' not in body:
                raise InstallError("Runtime Host is healthy but did not serve the Integrated Recorder setup page.")
    except urllib.error.HTTPError as exc:
        raise InstallError(f"Runtime Host setup page returned HTTP {exc.code}.") from None
    except (urllib.error.URLError, TimeoutError, OSError):
        raise InstallError(f"Runtime Host setup page is not reachable on bind address {bind}.") from None


def wait_for_runtime(
    port: int,
    release: dict[str, Any],
    timeout: int = 180,
    bind: str = "127.0.0.1",
    *, compose_file: Path | None = None, https_port: int = CONTAINER_HTTPS_PORT,
) -> dict[str, Any]:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirectHandler())
    deadline = time.monotonic() + timeout
    last_error = "not ready"
    while time.monotonic() < deadline:
        try:
            with opener.open(runtime_probe_url(bind, port, "/healthz"), timeout=3) as response:
                health = json.loads(response.read(8192).decode("utf-8"))
            if isinstance(health, dict) and health.get("status") == "ok":
                try:
                    status = get_setup_status(port, bind)
                except _RuntimeRedirect as redirect:
                    status = _check_redirected_runtime(redirect.location, bind, https_port, compose_file)
                else:
                    verify_browser_ui(port, bind)
                validate_setup_status(status, release)
                return status
        except InstallError as exc:
            last_error = str(exc)
        except (urllib.error.URLError, TimeoutError, OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            last_error = type(exc).__name__
        time.sleep(2)
    raise InstallError(
        f"Runtime Host did not become healthy on bind address {bind} within {timeout} seconds "
        f"({last_error}). Check local container logs."
    )


def network_settings(args: argparse.Namespace, existing: dict[str, Any] | None, install_dir: Path) -> tuple[str, int]:
    if args.bind:
        bind = normalize_bind(args.bind)
    elif existing and existing.get("bind"):
        bind = normalize_bind(existing["bind"])
    else:
        bind = "127.0.0.1"
    previous_bind = normalize_bind(existing.get("bind", "127.0.0.1")) if existing else None
    previous_port = (existing or {}).get("https_port")
    reusable_port = int(previous_port) if previous_port and previous_bind == bind else None
    port = choose_port(
        args.https_port,
        reusable_port,
        lambda value: bind_port_available(bind, value),
        CONTAINER_HTTPS_PORT,
        "--https-port",
        bind,
    )
    return bind, port


def release_record(release: dict[str, Any], commit: str, build_time: str, manifest: dict[str, Any]) -> dict[str, Any]:
    tag = release["tag_name"]
    return {
        "tag": tag,
        "source": REPOSITORY_SOURCE,
        "version": tag[1:],
        "commit": commit,
        "build_time": build_time,
        "channel": channel_for_tag(tag, bool(release.get("prerelease"))),
        "architecture_manifest": manifest.get("architecture"),
        "manifest_identity_checked": True,
        "manifest_signature_independently_verified": False,
    }


def read_pending(path: Path) -> dict[str, Any] | None:
    return load_metadata(path)


def prepare_release(api: GitHub, architecture: str, requested_version: str | None) -> tuple[dict[str, Any], str, str, dict[str, Any]]:
    repo = api.json("")
    if repo.get("full_name") != REPOSITORY:
        raise InstallError("GitHub repository identity is not the official integrated-recorder/core repository.")
    releases = api.releases()
    selected = select_release(releases, requested_version)
    tag = selected["tag_name"]
    channel = channel_for_tag(tag, bool(selected.get("prerelease")))
    commit = api.resolve_tag(tag)
    if not COMMIT_SHA.fullmatch(commit):
        raise InstallError("The selected release tag resolved to an invalid commit identity.")
    build_time = api.commit_timestamp(commit)
    manifest = api.manifest(selected, architecture, commit, build_time)
    identity = release_record(selected, commit, build_time, manifest)
    if identity["channel"] != channel:
        raise InstallError("Release channel resolution was inconsistent.")
    return selected, commit, build_time, identity


def validate_existing_recording_path(metadata: dict[str, Any], requested: Path | None) -> Path:
    try:
        stored = absolute_path(metadata["recordings_dir"], "stored recording directory")
    except (KeyError, TypeError):
        raise InstallError("Existing installation does not record its archive path; refusing to guess or remount it.") from None
    if requested is not None and requested != stored:
        raise InstallError("This installation already uses a different archive path. Data migration is not automatic; the existing path was preserved.")
    return stored


def cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        usage="%(prog)s --recordings-dir /absolute/path/to/recordings [options]",
        description="Install Integrated Recorder in local Docker Compose. Choose a dedicated recording directory on the Docker host. After installation, open the printed URL on this computer and create the first Owner account.",
    )
    parser.add_argument("--recordings-dir", help="absolute host directory for recordings (required for a fresh installation)")
    parser.add_argument("--port", type=int, help="browser HTTP port (default: 8080 if free, otherwise an available port)")
    parser.add_argument("--bind", help="host interface address (default: 127.0.0.1, local access only)")
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--version", help="pin a published official release tag")
    advanced = parser.add_argument_group("advanced options")
    advanced.add_argument("--dev-update-dir", help="dedicated read-only signed application inbox")
    advanced.add_argument("--dev-trust-file", help="dedicated development Ed25519 public trust JSON")
    selection.add_argument("--dev-commit", metavar="SHA", help="explicit unsigned development build from the official development branch (full SHA)")
    advanced.add_argument("--https-port", type=int, help="host port mapped to Runtime Host HTTPS (default: 8443 if free)")
    advanced.add_argument("--peer-stun-urls", help="optional comma-separated STUN ICE URLs")
    advanced.add_argument("--peer-turn-urls", help="optional comma-separated TURN ICE URLs")
    network = advanced.add_mutually_exclusive_group()
    network.add_argument("--identity-network-config", help="pin public Discovery origins and independent Witness keys from JSON")
    network.add_argument("--disable-identity-network", action="store_true", help="remove optional Discovery/Witness configuration, keeping local recordings")
    advanced.add_argument("--peer-turn-secret-file", help="private coturn REST shared-secret file mounted read-only for Control Plane")
    advanced.add_argument("--peer-turn-credential-ttl", help="short-lived coturn credential TTL from 1m through 10m (default: 5m)")
    advanced.add_argument("--peer-ice-relay-only", action=argparse.BooleanOptionalAction, default=None, help="require TURN relay candidates for peer sessions")
    advanced.add_argument("--disable-peer-ice", action="store_true", help="remove persisted optional STUN/TURN settings")
    advanced.add_argument("--install-dir", help="deployment metadata and exact release source (platform-specific user-data default)")
    advanced.add_argument("--upgrade", action="store_true", help="explicitly select/build another release for an existing installation")
    advanced.add_argument("--expected-running-image-id", metavar="SHA256", help="verify an explicitly identified live image when its tag moved")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = cli_parser().parse_args(argv)
    try:
        install(args)
        return 0
    except InstallError as exc:
        print(f"Integrated Recorder installation failed: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("Integrated Recorder installation interrupted. Existing Docker data was not removed.", file=sys.stderr)
        return 130


def install(args: argparse.Namespace) -> None:
    install_dir = absolute_path(args.install_dir, "installation directory") if args.install_dir else default_install_dir().resolve(strict=False)
    metadata_path = install_dir / "deployment.json"
    pending_path = install_dir / "deployment.pending.json"
    current = load_metadata(metadata_path)
    pending = read_pending(pending_path)
    stable_web = prepared_stable_web(install_dir, current)
    ensure_install_dir(install_dir, current is not None or pending is not None)
    requested_recordings = absolute_path(args.recordings_dir, "recording directory") if args.recordings_dir else None
    if current or pending:
        archive = validate_existing_recording_path(pending or current, requested_recordings)
    else:
        if requested_recordings is None:
            raise InstallError("A fresh installation requires --recordings-dir with an absolute host path.")
        archive = requested_recordings

    prior_deployment = pending or current
    auto_update_preference = application_update_preference(prior_deployment)
    selected_bind, selected_https_port = network_settings(args, prior_deployment, install_dir)
    selected_peer_ice = peer_ice_settings(args, prior_deployment)
    selected_network = identity_network_settings(args, prior_deployment)
    if pending and selected_network != pending.get("identity_network", {}):
        raise InstallError("Finish the pending installation before changing identity trust settings.")

    dev_commit = args.dev_commit
    requested_pin = development_pin(dev_commit) if dev_commit is not None else args.version
    if args.version and args.version.startswith(DEV_PREFIX):
        raise InstallError("Use --dev-commit for development builds.")
    if pending and requested_pin and pending["release"]["tag"] != requested_pin and (
        dev_commit or pending["release"].get("development_branch")
    ):
        raise InstallError("Resume the pending deployment before switching builds.")
    migrating_development = bool(current and current["release"].get("development_branch") and args.upgrade and not dev_commit)
    if migrating_development and requested_pin:
        match = re.fullmatch(r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)", requested_pin)
        if not match or tuple(map(int, match.groups())) < (0, 2, 1):
            raise InstallError("Refusing a downgrade. Development installations can migrate only to stable 0.2.1 or newer.")
    if migrating_development and pending and pending["release"].get("development_branch"):
        raise InstallError("Resume the pending development deployment before migrating to stable.")

    policy, stored_release = pinned_release_decision(
        current.get("release") if current else None,
        pending.get("release") if pending else None,
        requested_pin,
        bool(args.upgrade),
    )
    architecture = docker_preflight()
    verify_existing_state_volume(
        current is not None or bool(pending and pending.get("compose_started"))
    )
    if not current and not pending:
        existing = docker_existing_installation()
        if existing:
            raise InstallError(f"An existing Runtime Host Docker installation was detected ({existing}); no volume or container was changed.")

    api = GitHub()
    development = False
    if policy in ("preserve-current", "resume-pending") and stored_release:
        release_identity = dict(stored_release)
        if release_identity.get("architecture_manifest") != architecture:
            # The image is architecture-specific; a preexisting install is not silently moved across daemon architectures.
            raise InstallError("The active installation was built for a different Docker architecture; use a new install directory for a platform change.")
        if args.version and args.version != release_identity["tag"]:
            raise InstallError("Requested version does not match the pinned release.")
        if "build_time" not in release_identity or "channel" not in release_identity:
            raise InstallError("Pinned release metadata is incomplete; existing installation was left unchanged.")
        tag = release_identity["tag"]
        commit = release_identity["commit"]
        build_time = release_identity["build_time"]
        channel = release_identity["channel"]
        version = release_identity["version"]
        if release_identity.get("development_branch"):
            development = True
        release_identity.setdefault("manifest_identity_checked", True)
        release_identity.setdefault("manifest_signature_independently_verified", False)
    elif dev_commit:
        commit = dev_commit
        tag = development_pin(commit)
        version = tag[1:]
        channel = "prerelease"
        development = True
        build_time = None
        release_identity = {"manifest_identity_checked": False}
    else:
        selected_release, commit, build_time, release_identity = prepare_release(api, architecture, args.version)
        tag = selected_release["tag_name"]
        version = tag[1:]
        channel = release_identity["channel"]
        if channel == "prerelease":
            print(f"Notice: selected official prerelease {tag}.", file=sys.stderr)

    if migrating_development and (channel != "stable" or not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version)
                                  or tuple(map(int, version.split("."))) < (0, 2, 1)):
        raise InstallError("Development installations can migrate only to published stable 0.2.1 or newer.")
    if stable_web and current and current["release"].get("development_branch") and not args.upgrade:
        raise InstallError("The stable web bridge is configured. Pass --upgrade to migrate to the patched Host.")
    expected_id = args.expected_running_image_id
    if expected_id and (not current or not re.fullmatch(r"sha256:[0-9a-f]{64}", expected_id)):
        raise InstallError("--expected-running-image-id requires an existing installation and a full sha256 image ID.")
    rollback_image = live_rollback_image(install_dir, current, pending, expected_id) if current else None

    previous_bind = normalize_bind(prior_deployment.get("bind", "127.0.0.1")) if prior_deployment else None
    previous_http_port = None
    if prior_deployment and previous_bind == selected_bind:
        try:
            previous_http_port = int(prior_deployment["port"])
        except (KeyError, TypeError, ValueError):
            previous_http_port = None
    selected_port = choose_port(
        args.port,
        previous_http_port,
        lambda value: bind_port_available(selected_bind, value),
        8080,
        "--port",
        selected_bind,
    )

    volume = existing_archive_volume(current, pending)
    trust_prior = dict(prior_deployment or {})
    if migrating_development:
        trust_prior.pop("dev_updates", None)
    dev_updates = dev_update_settings(args, trust_prior, development)
    if pending and dev_updates != pending.get("dev_updates"):
        raise InstallError("Resume the pending deployment before enabling development updates.")
    archive_created = False if volume else ensure_archive_dir(archive)
    if development:
        source_dir, local_build_time = development_source(install_dir, commit)
        if current and current["release"].get("development_branch"):
            old = current["release"]["commit"]
            if old != commit and run(["git", "-C", str(source_dir), "merge-base", "--is-ancestor", old, commit], check=False).returncode:
                raise InstallError("Development updates must move forward on the same branch.")
    else:
        source_dir, local_build_time = prepare_source(install_dir, {"tag": tag}, commit, api)
    if (not development or stored_release) and parse_timestamp(local_build_time) != parse_timestamp(build_time):
        raise InstallError("Git committer time differs from pinned commit metadata.")
    # Use Git's exact %cI representation, matching the official release job.
    build_time = local_build_time
    release_identity["build_time"] = build_time
    image = f"localhost/integrated-recorder-core:{commit}"
    release_data = {
        "tag": tag,
        "source": REPOSITORY_SOURCE,
        "version": version,
        "commit": commit,
        "build_time": build_time,
        "channel": channel,
        "architecture_manifest": architecture,
        "manifest_identity_checked": bool(release_identity.get("manifest_identity_checked")),
        "manifest_signature_independently_verified": False,
    }
    if development:
        release_data["development_branch"] = DEV_BRANCH
        print(f"Development build {commit}: not a published or signed release.", file=sys.stderr)
    bundle_upgrade_from = None
    if policy in ("resume-pending", "select-upgrade"):
        if pending and isinstance(pending.get("bundle_upgrade_from"), dict):
            bundle_upgrade_from = pending["bundle_upgrade_from"]
        current_release = current.get("release") if current else None
        target_differs = isinstance(current_release, dict) and (
            current_release.get("version") != release_data["version"]
            or str(current_release.get("commit", "")).lower() != release_data["commit"].lower()
        )
        if bundle_upgrade_from is None and current and target_differs:
            # Older installers did not write this transition identity. Derive
            # it only from a complete official installer deployment record so
            # the RC9 -> fixed-image retry remains resumable.
            bundle_upgrade_from = previous_image_bundle_identity(current)
    candidate = {
        "schema_version": 1,
        "application_auto_update": auto_update_preference,
        "repository": REPOSITORY,
        "release": release_data,
        "recordings_dir": str(archive),
        "port": selected_port,
        "architecture": architecture,
        "compose_project": COMPOSE_PROJECT,
        "state_volume": STATE_VOLUME,
        "source_dir": str(source_dir),
        "image": image,
        "network_exposure": selected_bind,
        "bind": selected_bind,
        "https_port": selected_https_port,
        "container_uid": CONTAINER_UID,
        "container_gid": CONTAINER_GID,
        "peer_ice": selected_peer_ice,
        "identity_network": selected_network,
    }
    # Once Compose may have written application state, every later attempt
    # must require that volume, even if a retry stops during image preflight.
    if pending and pending.get("compose_started"):
        candidate["compose_started"] = True
        if pending.get("candidate_image_id"):
            candidate["candidate_image_id"] = pending["candidate_image_id"]
    if bundle_upgrade_from is not None:
        candidate["bundle_upgrade_from"] = bundle_upgrade_from
        if (not development and channel == "stable" and re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version)
                and tuple(map(int, version.split("."))) >= (0, 2, 1)):
            candidate["upgrade_bundled_local"] = True
            if (source_dir / "internal/runtimehost/bootstrap/install_commit.go").is_file():
                # The one-use transition environment remains in the running
                # container after compose.pending.yaml is promoted. A fresh
                # receipt per attempt prevents an earlier success unlocking it.
                candidate["install_commit_id"] = os.urandom(16).hex()
    if volume:
        candidate["recordings_volume"] = volume
    if dev_updates:
        candidate["dev_updates"] = dev_updates
    if rollback_image:
        candidate["rollback_image_id"] = rollback_image
    if stable_web:
        candidate["stable_web"] = stable_web
    elif migrating_development:
        keys = (current.get("dev_updates") or {}).get("keys")
        if keys:
            candidate["release_trusted_keys"] = keys
    elif (prior_deployment or {}).get("release_trusted_keys"):
        candidate["release_trusted_keys"] = prior_deployment["release_trusted_keys"]
    old_compose = install_dir / "compose.yaml"
    candidate_compose = install_dir / "compose.pending.yaml"
    write_compose(candidate_compose, candidate)
    write_metadata(pending_path, candidate)

    run(compose_command(candidate_compose, "build", "archiver"), capture=False)
    candidate_image = run(["docker", "image", "inspect", "--format", "{{.Id}}", image]).stdout.strip()
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", candidate_image):
        raise InstallError("Docker did not return a valid immutable candidate image ID.")
    verify_image_labels(candidate_image, release_data)
    verify_image_binaries(candidate_image, release_data)
    candidate["candidate_image_id"] = candidate_image
    verify_peer_ice_secret_access(candidate_compose, candidate)
    if volume:
        probe_archive_permissions(candidate_image, archive, False, volume)
        # An old operator override can be absent from the base compose file.
        # Even a pre-activation rollback must retain the live NFS mount.
        if current and not current.get("recordings_volume"):
            current["recordings_volume"] = volume
            rollback_config = dict(current)
            if stable_web:
                rollback_config.pop("dev_updates", None)
                rollback_config["stable_web"] = stable_web
                current["stable_web"] = stable_web
            write_compose(old_compose, rollback_config)
            write_metadata(metadata_path, current)
    else:
        probe_archive_permissions(candidate_image, archive, archive_created)

    try:
        if run(["docker", "image", "inspect", "--format", "{{.Id}}", image]).stdout.strip() != candidate_image:
            raise InstallError("The candidate image tag changed after verification; no container was started.")
        candidate["compose_started"] = True
        write_metadata(pending_path, candidate)
        run(compose_command(candidate_compose, "up", "-d", "--no-build", "--pull", "never", "--wait", "--wait-timeout", str(COMPOSE_WAIT_SECONDS), "archiver"), capture=False)
        ids = run(compose_command(candidate_compose, "ps", "-q", "archiver")).stdout.split()
        if len(ids) != 1 or run(["docker", "inspect", "--format", "{{.Image}}", ids[0]]).stdout.strip() != candidate_image:
            raise InstallError("The running candidate does not match the verified image ID.")
        setup_status = wait_for_runtime(selected_port, release_data, bind=selected_bind,
                                        timeout=COMPOSE_WAIT_SECONDS, compose_file=candidate_compose, https_port=selected_https_port)
        if candidate.get("upgrade_bundled_local") and candidate_generation_state(candidate_compose, release_data) != "committed":
            raise InstallError("The patched Host is ready but the selected application generation is not active.")
    except InstallError:
        generation_state = candidate_generation_state(candidate_compose, release_data) if current is not None else "unknown"
        if generation_state == "committed":
            print(
                "The candidate application generation is already active; the installer kept the candidate image and pending metadata. "
                "Retry the same installation to resume verification. The previous image was not restored over newer durable generation state.",
                file=sys.stderr,
            )
        elif generation_state == "unknown":
            print(
                "The candidate generation state could not be confirmed; the installer kept the candidate image and pending metadata rather than risk restoring an incompatible previous image.",
                file=sys.stderr,
            )
        elif old_compose.is_file() and current is not None:
            try:
                with tempfile.TemporaryDirectory(prefix="ir-rollback-") as tmp:
                    override = Path(tmp) / "image.yaml"
                    override.write_text("services:\n  archiver:\n    image: " + quote_yaml(rollback_image) + "\n")
                    run(compose_command(old_compose, "-f", str(override), "up", "-d", "--no-build", "--pull", "never",
                                        "--wait", "--wait-timeout", str(COMPOSE_WAIT_SECONDS), "archiver"), capture=False)
            except InstallError:
                print("The previous Compose definition could not be restored automatically; its data volume was not removed.", file=sys.stderr)
        raise

    # The durable active generation now carries the exact image build
    # identity. The one-shot legacy transition hint is no longer needed for
    # subsequent restarts or Compose recreations.
    candidate.pop("bundle_upgrade_from", None)
    install_id = candidate.pop("install_commit_id", None)
    if candidate.pop("upgrade_bundled_local", None):
        # The old trust stays in the rollback Compose until commit. Never
        # promote a development inbox key to a stable update authority.
        if "release_trusted_keys" in candidate:
            retained = remove_development_trust(candidate["release_trusted_keys"])
            if retained:
                candidate["release_trusted_keys"] = retained
            else:
                candidate.pop("release_trusted_keys")
        if stable_web:
            candidate["stable_web"]["keys"] = remove_development_trust(stable_web["keys"])
    write_compose(candidate_compose, candidate)
    os.replace(candidate_compose, old_compose)
    candidate.pop("compose_started", None)
    candidate.pop("candidate_image_id", None)
    candidate.pop("rollback_image_id", None)
    candidate["installed_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
    candidate["setup_state"] = setup_status["state"]
    candidate["owner_setup_required"] = not bool(setup_status.get("administrator_configured")) and not bool(setup_status.get("auth_disabled"))
    write_metadata(metadata_path, candidate)
    try:
        pending_path.unlink()
    except FileNotFoundError:
        pass

    if install_id:
        confirm_install_commit(ids[0], install_id)
    print_install_result(install_dir, candidate)


def print_install_result(install_dir: Path, metadata: dict[str, Any]) -> None:
    release = metadata["release"]
    bind = metadata.get("bind", "127.0.0.1")
    display_host = discover_host_address() if bind == "0.0.0.0" else bind
    if ":" in display_host and not display_host.startswith("["):
        display_host = f"[{display_host}]"
    url = f"http://{display_host}:{metadata['port']}/"
    local_host = {"0.0.0.0": "127.0.0.1", "::": "::1"}.get(bind, bind)
    if ":" in local_host:
        local_host = f"[{local_host}]"
    local_url = f"http://{local_host}:{metadata['port']}/setup"
    https_url = f"https://{display_host}:{metadata.get('https_port', CONTAINER_HTTPS_PORT)}/"
    bind_description = f"{bind}:{metadata['port']} (HTTP), {bind}:{metadata.get('https_port', CONTAINER_HTTPS_PORT)} (HTTPS; enable in Web UI)"
    print("Integrated Recorder is running.")
    if release.get("development_branch"):
        print(f"Development build: {release['version']} (unsigned, not published)")
    else:
        print(f"Release: {release['tag']} ({release['channel']})")
    print(f"Source commit: {release['commit']}")
    print(f"Docker image: {metadata['image']}")
    print(f"Application state: Docker volume {metadata['state_volume']} mounted at /data")
    print(f"Recording archives: {metadata.get('recordings_volume') or metadata['recordings_dir']} mounted at /data/recordings")
    print(f"Container identity: {metadata['container_uid']}:{metadata['container_gid']}")
    print(f"Network exposure: {bind_description}")
    print(f"Open on this computer: {local_url}")
    print("For a remote Docker host, use an SSH tunnel from your browser computer:")
    print(f"  ssh -N -L {metadata['port']}:{local_host}:{metadata['port']} user@server")
    print(f"  Then open http://127.0.0.1:{metadata['port']}/setup locally. Replace user@server with your SSH destination.")
    if metadata["port"] != 8080:
        print(f"Selected HTTP port: {metadata['port']} (use the URL above).")
    if bind not in ("127.0.0.1", "::1"):
        print(f"Network address: {url.rstrip('/')}/setup")
    print(f"HTTPS URL after enabling it in Web UI: {https_url}")
    if metadata.get("owner_setup_required"):
        print("Create the first Owner account in the browser. Choose its login and password; the installer does not create credentials.")
        if bind not in ("127.0.0.1", "::1"):
            print("Warning: the first browser to create an account becomes Owner. Restrict network access until you create your account.")
            print("Warning: this explicit LAN binding is not encrypted until HTTPS is enabled in the Web UI.")
    else:
        print("Existing account state was preserved; Owner onboarding was not repeated.")
    compose = f"docker compose --project-name {COMPOSE_PROJECT} --file {shlex_quote(str(install_dir / 'compose.yaml'))}"
    print("Operations:")
    print(f"  {compose} logs -f archiver")
    print(f"  {compose} stop")
    print(f"  {compose} start")
    print(f"  {compose} restart")
    stable_web = metadata.get("stable_web")
    dev = metadata.get("dev_updates")
    keys = stable_web["keys"] if stable_web else dev["keys"] if dev else metadata.get("release_trusted_keys")
    _, automatic_updates = stable_update_trust(metadata, keys)
    if automatic_updates and metadata.get("application_auto_update", True):
        print("Signed stable application updates default to automatic. Set IR_APPLICATION_AUTO_UPDATE=0 to opt out.")
    elif automatic_updates:
        print("Automatic stable application updates are disabled by the installer preference.")
    else:
        print("Automatic stable application updates are unavailable for this deployment.")


def discover_host_address() -> str:
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.connect(("1.1.1.1", 53))
            return probe.getsockname()[0]
    except OSError:
        return "127.0.0.1"


if __name__ == "__main__":
    raise SystemExit(main())
