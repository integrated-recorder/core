"""Live update acceptance inside the isolated Docker/NFSv3 adoption test.

Exercise the previous Host's Chrome update and the candidate Host's automated
updates. The adoption job uses a per-run key for the candidate and two future
version fixtures. Only the separate signed-upgrade job uses official assets.
"""
import base64
import hashlib
import http.server
import json
import os
from pathlib import Path
import re
import subprocess
import threading
import time
import urllib.request

import test_storage_provider_linux_acceptance as fixtures


MEDIA_SECONDS = 180


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def prepare(root):
    from cryptography.hazmat.primitives import serialization as enc
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    sha = os.environ["GITHUB_SHA"]
    require(os.environ.get("GITHUB_ACTIONS") == "true" and os.environ.get("IR_RUNNER_KIND") == "github-hosted"
            and os.environ.get("GITHUB_REPOSITORY") == "integrated-recorder/core"
            and root.parent == Path("/tmp") and root.name.startswith("ir-nfs-adoption.")
            and subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip() == sha,
            "disposable candidate runner required")
    stamp = subprocess.check_output(["git", "show", "-s", "--format=%cI", sha], text=True).strip()
    inbox = root / "live-feed"
    inbox.mkdir(mode=0o755)
    build = root / "live-build"
    build.mkdir(mode=0o700)
    env = dict(os.environ, CGO_ENABLED="0")
    env.pop("IR_INSTALL_GITHUB_API_TOKEN", None)
    require("IR_RELEASE_SIGNING_PRIVATE_KEY_BASE64" not in env, "no production keys in acceptance job")
    key = Ed25519PrivateKey.generate()
    seed = key.private_bytes(enc.Encoding.Raw, enc.PrivateFormat.Raw, enc.NoEncryption())
    public = key.public_key().public_bytes(enc.Encoding.Raw, enc.PublicFormat.Raw)
    subprocess.run(["go", "build", "-buildvcs=false", "-trimpath", "-o", str(build / "pack"),
                    "./cmd/release-pack"], check=True, env=env)
    for version in ("0.2.8", "0.2.9", "0.2.10"):
        print("Building test-only signed fixture", version, sha, flush=True)
        package = inbox / version
        flags = "-s -w" + "".join(f" -X github.com/integrated-recorder/core/internal/buildinfo.{name}={value}"
                                for name, value in (("version", version), ("commit", sha),
                                                    ("buildTime", stamp), ("releaseChannel", "stable")))
        args = [str(build / "pack"), "-version", version, "-commit", sha, "-build-time", stamp,
                "-channel", "stable", "-platform", "linux", "-architecture", "amd64",
                "-include-public-key", "-key-id", "nfs-acceptance", "-output", str(package)]
        for role in ("runtime-host", "control-plane", "recorder-engine", "adapter-runtime"):
            cmd = "bundled-plugins" if role == "adapter-runtime" else role
            subprocess.run(["go", "build", "-buildvcs=false", "-trimpath", "-ldflags", flags,
                            "-o", str(build / role), "./cmd/" + cmd], check=True, env=env)
            args.extend(["-" + role, str(build / role)])
        # The disposable private key never enters the container, argv, logs or the checkout.
        subprocess.run(args, check=True, env=dict(env, IR_RELEASE_SIGNING_PRIVATE_KEY_BASE64=
                                                  base64.b64encode(seed + public).decode("ascii")))
        package.chmod(0o755)
        for path in package.iterdir():
            path.chmod(0o644)
    make_segments(build, env)


def make_segments(build, env):
    subprocess.run(["ffmpeg", "-nostdin", "-loglevel", "error", "-f", "lavfi", "-i",
                    "testsrc2=size=160x90:rate=10", "-t", str(MEDIA_SECONDS), "-c:v", "libx264", "-preset", "ultrafast",
                    "-g", "10", "-sc_threshold", "0", "-bf", "0", "-f", "hls", "-hls_time", "1",
                    "-start_number", "1", "-hls_list_size", "0", "part.m3u8"], cwd=build, env=env, check=True)


class Broadcast(http.server.BaseHTTPRequestHandler):
    """A real advancing H.264 HLS timeline plus an unseekable byte input."""

    def log_message(self, *args):
        pass

    def do_GET(self):
        stream = self.server
        if self.path == "/raw":
            stream.opens += 1
            if stream.opens > 1:
                self.send_error(409)
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.end_headers()
            for i in range(512):
                chunk = hashlib.shake_256(str(i).encode()).digest(256 << 10)
                self.wfile.write(chunk)
                stream.raw.extend(chunk)
                if stream.finish.wait(.25):
                    tail = b"partial last unit"
                    self.wfile.write(tail)
                    stream.raw.extend(tail)
                    stream.sent.set()
                    return
            return
        if self.path == "/live.m3u8":
            end = stream.end
            count = end or min(len(stream.media), 4 + int(time.monotonic() - stream.started))
            playlist = "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:1\n"
            playlist += "".join(f"#EXTINF:1,\npart{i}.ts\n" for i in range(1, count + 1))
            data = (playlist + ("#EXT-X-ENDLIST\n" if end else "")).encode()
            kind = "application/vnd.apple.mpegurl"
        elif self.path in stream.media:
            data = stream.media[self.path]
            kind = "video/mp2t"
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def identity(container):
    info = json.loads(fixtures.docker(["inspect", "--format", "{{json .State}}", container]).stdout)
    require(info["Running"] and info["Pid"] > 0, "Host stopped")
    return info["Pid"], info["StartedAt"]


def stored(container, name):
    return json.loads(fixtures.docker(["exec", container, "cat", "/data/runtime/" + name]).stdout)


def writer(container, rid):
    entry = stored(container, f"recording-owners/{rid}.json")
    require(entry["recording_id"] == rid and entry.get("state", "active") == "active", "owner fenced")
    return entry["engine_generation"], entry["epoch"]


def pins(container):
    snapshot, active = fixtures.active_generation(container)
    adapters = stored(container, "adapters/sets/" + active["adapter_set_id"] + "/adapter-set.json")
    hls = next(x for x in adapters["entries"] if x["adapter_id"] == "hls")
    storage = stored(container, "storage-providers/sets/" + active["storage_provider_set_id"] + "/manifest.json")
    return (snapshot["active_generation_id"], hls["artifact_sha256"], storage["artifact"]["digest"],
            active["storage_provider_set_id"], active.get("storage_instance_id", ""))


def installed_adapter_digest(container, version, commit):
    # Match install.ReleaseDirectoryID and inspect the Host-verified release.
    require(re.fullmatch(r"[0-9a-f]{40}", commit), "invalid release commit")
    release_id = hashlib.sha256((version + "\0" + commit.lower()).encode()).hexdigest()
    directory = "/data/runtime/releases/release-" + release_id
    manifest = stored(container, "releases/release-" + release_id + "/release.json")
    require(manifest["release_version"] == version and manifest["commit"].lower() == commit.lower()
            and manifest["channel"] == "stable", "unexpected installed release")
    artifacts = [a for a in manifest["artifacts"] if a["role"] == "adapter-runtime"]
    require(len(artifacts) == 1, "ambiguous signed adapter role")
    artifact = artifacts[0]
    require(re.fullmatch(r"[A-Za-z0-9_.-]+", artifact["filename"]) and ".." not in artifact["filename"]
            and re.fullmatch(r"[0-9a-f]{64}", artifact["sha256"]) and artifact["size"] > 0,
            "invalid signed adapter identity")
    path = directory + "/" + artifact["filename"]
    actual = fixtures.docker(["exec", container, "sha256sum", path]).stdout.split()[0]
    size = int(fixtures.docker(["exec", container, "stat", "-c", "%s", path]).stdout.strip())
    require(actual == artifact["sha256"] and size == artifact["size"], "installed adapter bytes differ")
    return actual


def verify_plugin_pins(before, after, provider, signed_digest):
    # v0.2.6 keeps the original pins. From v0.2.7 both bundled roles
    # advance to the same signed bytes. An external provider stays pinned.
    if signed_digest is None:
        require(after[1:] == before[1:], "legacy Host replaced a pinned plugin")
        return
    require(after[1] == signed_digest != before[1], "signed HLS adapter not activated")
    if provider == "local":
        require(after[2] == signed_digest != before[2] and after[3] != before[3] and after[4] == before[4],
                "local provider did not switch to signed bytes on the same instance")
    else:
        require(after[2:] == before[2:], "external storage provider unexpectedly replaced")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def verify(port, session, ids, segments, raw):
    base = f"http://127.0.0.1:{port}/api/recordings/"
    hls = ids[0]
    opener = urllib.request.build_opener(NoRedirect())

    def read(url, limit):
        with opener.open(urllib.request.Request(url, headers={"Cookie": session}), timeout=30) as res:
            require(res.status == 200, "recorded object unavailable")
            return res.read(limit + 1)

    prefix = f"/api/recordings/{hls}/play/"
    playlist = read(base + hls + "/play/tracks/main/playlist.m3u8", 65536).decode().splitlines()
    paths = [line for line in playlist if line and not line.startswith("#")]
    require(playlist[-1] == "#EXT-X-ENDLIST" and "#EXT-X-GAP" not in playlist
            and len(paths) == len(segments) == len(set(paths)), "incomplete or duplicated playlist")
    for path, payload in zip(paths, segments):
        require(path.startswith(prefix) and ".." not in path, "unexpected VOD resource")
        require(read(f"http://127.0.0.1:{port}" + path, len(payload)) == payload, "segment bytes or order changed")
    if len(ids) == 2:
        require(read(base + ids[1] + "/original", len(raw)) == raw, "continuous input bytes changed")


def no_gaps(detail):
    # A failed sharded history lookup can omit both arrays. Never treat an
    # absent history as proof when the server cannot read it.
    stats = detail["statistics"]
    if detail["format_version"] == 2 and detail.get("gap_history_status") != "available":
        return False
    return (not detail.get("gaps") and not detail.get("gap_history")
            and not detail.get("gap_history_truncated")
            and stats["gap_count"] == stats["gap_segment_count"] == 0
            and (detail.get("sharded_archive") or {}).get("gap_count", 0) == 0)


def exercise(root, container, port, session, network, provider, version, *, web_activate=None, signed_bundle=None):
    """Return the exact reference media for verification again after cold restart."""
    api = fixtures.installed_api
    link = json.loads(fixtures.docker(["network", "inspect", network]).stdout)[0]
    gateway = "192.31.196.249"
    require(link["Internal"] and link["IPAM"]["Config"][0]["Gateway"] == gateway, "unexpected input link")
    host = identity(container)
    before = pins(container)
    previous = api(port, session, "/api/runtime/update")
    require(previous["default_engine"]["id"] == before[0], "unexpected default engine")
    automatic = web_activate is None
    if automatic:
        require(previous["automatic_update"]["enabled"], "automatic update worker unavailable")
    else:
        require((previous["host"]["version"], version) in (("0.2.6", "0.2.7"), ("0.2.7", "0.2.8")), "unexpected web upgrade")
    require(api(port, session, "/api/runtime/storage/provider")["primary"]["provider_id"] == provider,
            "unexpected archive provider")
    feed = root / "live-feed"
    bundle = feed / version if automatic else signed_bundle
    digest = None
    if automatic or previous["host"]["version"] == "0.2.7":
        require(bundle is not None, "missing verified application bundle")
        digest = hashlib.sha256((bundle / "adapter-runtime-linux-amd64").read_bytes()).hexdigest()
    mode = "automatic" if automatic else "web"
    print("Starting live", mode, "update on", provider, "Host", previous["host"]["version"],
          "app", previous["application"]["version"], "target", version, flush=True)
    with http.server.ThreadingHTTPServer((gateway, 0), Broadcast) as stream:
        stream.media = {f"/part{i}.ts": (root / "live-build" / f"part{i}.ts").read_bytes()
                        for i in range(1, MEDIA_SECONDS + 1)}
        require(len(set(stream.media.values())) == MEDIA_SECONDS, "non-distinct input segments")
        stream.opens = stream.end = 0
        stream.finish, stream.sent = threading.Event(), threading.Event()
        stream.raw = bytearray()
        stream.started = time.monotonic()
        thread = threading.Thread(target=stream.serve_forever, daemon=True)
        thread.start()

        def start(path, fmt):
            item = api(port, session, "/api/recordings", "POST", {
                "adapter_id": "hls", "title": provider + " live " + fmt, "preview_mode": "disabled",
                "input": {"manifest_url": f"http://{gateway}:{stream.server_port}/{path}", "format": fmt},
            })
            require(re.fullmatch("[0-9a-f]{32}", item["id"]), "invalid recording ID")
            return item["id"]

        def live(rid):
            data = api(port, session, "/api/recordings/" + rid)
            require(data["id"] == rid and data["state"] == "recording" and no_gaps(data),
                    "recording stopped, gap detected or history unavailable")
            return data["segment_count"]

        try:
            ids = [start("live.m3u8", "hls")]
            if automatic:
                ids.append(start("raw", "stream"))
            while live(ids[0]) < 4 or (automatic and live(ids[1]) < 1):
                require(time.monotonic() - stream.started < 30, "media not committed before update")
                time.sleep(.25)
            initial = [writer(container, rid) for rid in ids]
            require(all(w[0] == before[0] for w in initial), "unexpected initial owner")
            started = time.monotonic()
            if automatic:
                # No update API calls. Only expose the next signed bundle.
                if (feed / "current").exists():
                    (feed / "current").rename(feed / "previous")
                (feed / version).rename(feed / "current")
            else:
                web_activate()
            deadline = started + (60 if automatic else 120)
            while True:
                counts = [live(rid) for rid in ids]
                state = api(port, session, "/api/runtime/update")
                auto = state.get("automatic_update", {})
                if (state["application"]["version"] == version and (not automatic or auto.get("last_success_at"))
                        and state["default_engine"]["id"] != before[0]):
                    target = state["default_engine"]["id"]
                    if all(writer(container, rid) == (target, old[1] + 1) for rid, old in zip(ids, initial)):
                        break
                require(time.monotonic() < deadline,
                        "handover timeout: " + str((state["application"]["version"], auto.get("state"),
                                                   auto.get("last_failure_code"),
                                                   (state.get("handover_diagnostic") or {}).get("reason_code"))))
                time.sleep(.25)
            latency = time.monotonic() - started
            after = pins(container)
            require(after[0] == target == state["active_control"]["id"], "application generation not activated")
            if digest is not None:
                require(installed_adapter_digest(container, version, os.environ["GITHUB_SHA"]) == digest,
                        "installed adapter differs from the verified bundle")
            verify_plugin_pins(before, after, provider, digest)
            require(state["host"] == previous["host"] and
                    all(state[r]["version"] == version and state[r]["commit"] == os.environ["GITHUB_SHA"]
                        for r in ("active_control", "default_engine", "application")), "unexpected runtime builds")
            # Require multiple new commits on the receiving engine before EOF.
            while any(live(rid) < count + 2 for rid, count in zip(ids, counts)):
                require(time.monotonic() < deadline + 20, "no forward progress on receiving engine")
                time.sleep(.25)
            stream.end = 6 + int(time.monotonic() - stream.started)
            require(stream.end <= len(stream.media), "fixture exhausted")
            stream.finish.set()
            if automatic:
                require(stream.sent.wait(5) and stream.opens == 1, "upstream byte connection was not preserved")
            for rid in ids:
                for _ in range(160):
                    detail = api(port, session, "/api/recordings/" + rid)
                    if detail["state"] == "completed":
                        require(no_gaps(detail), "gap at EOF or history unavailable")
                        break
                    require(detail["state"] == "recording", "unexpected terminal state")
                    time.sleep(.25)
                else:
                    raise AssertionError("recording did not complete at EOF")
            segments = list(stream.media.values())[:stream.end]
            require(stream.opens == int(automatic) and identity(container) == host, "input or Host restarted")
            require(api(port, session, "/api/runtime/storage/provider")["primary"]["provider_id"] == provider,
                    "primary storage provider changed")
            fixtures.assert_authenticated_session(port, session)
            verify(port, session, ids, segments, stream.raw)
            print(f"Live NFSv3 PASS provider={provider} mode={mode} same_pid={host[0]} owners={len(ids)} epoch_delta=1 "
                  f"segments={stream.end} raw_bytes={len(stream.raw)} connections={stream.opens} "
                  f"update_to_ownership_seconds={latency:.3f} gaps=0 byte_exact=yes", flush=True)
            return ids, segments, stream.raw
        finally:
            stream.finish.set()
            stream.shutdown()
            thread.join(5)
