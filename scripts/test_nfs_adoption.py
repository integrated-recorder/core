"""Official NFS provider adoption on the disposable Linux acceptance runner."""

import http.server
import json
import os
from pathlib import Path
import re
import subprocess
import threading
import time
import unittest
from unittest import mock
import urllib.error
import urllib.request
import uuid

import install
import test_storage_provider_linux_acceptance as fixtures


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def hashes(root):
    # The archive contains private files owned by the product's UID. Read
    # through the independent kernel NFS mount as that same numeric UID.
    program = """
import hashlib, json, pathlib, sys
root = pathlib.Path(sys.argv[1])
result = {}
for path in sorted(root.rglob("*")):
    if path.is_symlink():
        raise SystemExit("unexpected archive symlink")
    if path.is_file():
        result[str(path.relative_to(root))] = hashlib.sha256(path.read_bytes()).hexdigest()
print(json.dumps(result))
"""
    output = subprocess.check_output(
        ["sudo", "setpriv", "--reuid=10001", "--regid=10001", "--clear-groups",
         "/usr/bin/python3", "-c", program, str(root)], text=True)
    result = json.loads(output)
    require(bool(result), "the baseline archive is empty")
    return result


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def browser(port, session, exported, step, instance=""):
    env = dict(os.environ, IR_TEST_ORIGIN=f"http://127.0.0.1:{port}", IR_TEST_COOKIE=session,
               IR_TEST_NFS_EXPORT=str(exported), IR_TEST_NFS_STEP=step, IR_TEST_NFS_ID=instance)
    env.pop("IR_INSTALL_GITHUB_API_TOKEN", None)
    raw = subprocess.check_output(["node", "scripts/test-nfs-adoption.mjs"], env=env, text=True, timeout=360)
    print(f"Chrome NFS {step} verified", flush=True)
    return json.loads(raw) if raw else None


class TestStream(http.server.BaseHTTPRequestHandler):
    # Existing three-second H.264 fixture. Serve only four known files and
    # the playlist on the disposable, internal Docker link.
    playlist = (b'#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:0\n'
                b'#EXT-X-MAP:URI="init.mp4"\n#EXTINF:1,\nsegment00.m4s\n#EXTINF:1,\nsegment01.m4s\n'
                b'#EXTINF:1,\nsegment02.m4s\n#EXT-X-ENDLIST\n')
    files = {"/" + name: (Path(__file__).resolve().parents[1] / "web/e2e/fixtures/peer-playback" / name).read_bytes()
             for name in ("init.mp4", "segment00.m4s", "segment01.m4s", "segment02.m4s")}

    def do_GET(self):
        playlist = self.path == "/live.m3u8"
        data = self.playlist if playlist else self.files.get(self.path)
        if data is None:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/vnd.apple.mpegurl" if playlist else "video/mp4")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


def record(port, owner, network, title, *, stream=False):
    # Reuse the performance suite's internal-only source link. No production
    # allowlist, URL guard or authentication setting is changed for this test.
    link = json.loads(fixtures.docker(["network", "inspect", network]).stdout)[0]
    gateway = "192.31.196.249"
    require(link["Internal"] and link["IPAM"]["Config"][0]["Gateway"] == gateway, "unexpected source link")
    with http.server.ThreadingHTTPServer((gateway, 0), TestStream) as source:
        thread = threading.Thread(target=source.serve_forever, daemon=True)
        thread.start()
        try:
            source_input = {"manifest_url": f"http://{gateway}:{source.server_port}/live.m3u8"}
            if stream:
                source_input = {"manifest_url": f"http://{gateway}:{source.server_port}/segment00.m4s",
                                "format": "stream"}
            item = api(port, owner, "/api/recordings", "POST", {
                "adapter_id": "hls", "title": title, "preview_mode": "disabled",
                "input": source_input,
            }, expected=201)
            rid = item["id"]
            require(re.fullmatch("[0-9a-f]{32}", rid), "unexpected recording ID")
            for _ in range(180):
                state = api(port, owner, "/api/recordings/" + rid)["state"]
                if state == "completed":
                    return rid
                require(state == "recording", "capture did not finish normally")
                time.sleep(0.5)
            raise AssertionError("capture timed out")
        finally:
            source.shutdown()
            thread.join(5)


def verify_original(port, owner, rid):
    expected = TestStream.files["/segment00.m4s"]
    req = urllib.request.Request(f"http://127.0.0.1:{port}/api/recordings/{rid}/original",
                                 headers={"Cookie": owner})
    with urllib.request.build_opener(NoRedirect()).open(req, timeout=30) as response:
        require(response.status == 200 and response.read(len(expected) + 1) == expected,
                "original byte stream changed")
    print("Verified stream original through authenticated download", flush=True)


def verify_capture(port, viewer, rid):
    base = f"/api/recordings/{rid}/play/"

    def read(path):
        require(path.startswith(base) and ".." not in path, "unexpected playback resource")
        req = urllib.request.Request(f"http://127.0.0.1:{port}" + path, headers={"Cookie": viewer})
        with urllib.request.build_opener(NoRedirect()).open(req, timeout=20) as response:
            require(response.status == 200, "playback request failed")
            return response.read(65536)

    lines = read(base + "tracks/main/playlist.m3u8").decode().splitlines()
    require(lines[-1] == "#EXT-X-ENDLIST", "missing terminal playlist")
    init = [line.split('"')[1] for line in lines if line.startswith('#EXT-X-MAP:URI="')]
    media = [line for line in lines if line and not line.startswith("#")]
    require(len(init) == 1 and len(media) == 3, "missing init or media objects")
    require([read(path) for path in init + media] == list(TestStream.files.values()),
            "recorded media differs from the input stream")
    print("Viewer VOD matched the original H.264 init and 3 ordered segments", flush=True)


def api(port, cookie, path, method="GET", body=None, expected=200, *, tls_context=None):
    origin = f"{'https' if tls_context else 'http'}://127.0.0.1:{port}"
    headers = {"Cookie": cookie, "Origin": origin}
    if body is not None:
        import http.cookies
        headers["Content-Type"] = "application/json"
        headers["X-CSRF-Token"] = http.cookies.SimpleCookie(cookie)["ir_csrf"].value
    request = urllib.request.Request(origin + path, method=method, headers=headers,
                                     data=None if body is None else json.dumps(body).encode())
    try:
        handlers = [NoRedirect()]
        if tls_context:
            handlers.append(urllib.request.HTTPSHandler(context=tls_context))
        response = urllib.request.build_opener(*handlers).open(request, timeout=180)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        require(response.status == expected, f"{method} {path}: HTTP {response.status}, expected {expected}")
        raw = response.read()
        return json.loads(raw) if raw else None


def wait_ready(port):
    for _ in range(180):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=2) as response:
                if response.status == 200:
                    return
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(1)
    raise AssertionError("candidate Runtime Host did not become healthy")


def active_set(container):
    state, generation = fixtures.active_generation(container)
    require(bool(generation.get("storage_provider_set_id")), "active generation has no storage pin")
    return generation["storage_provider_set_id"]


def write_fixture(container, action, set_id):
    binary = os.environ["IR_DOCKER_ARCHIVE_FIXTURE_BINARY"]
    target = "/tmp/ir-nfs-adoption-write.test"
    fixtures.docker(["cp", binary, f"{container}:{target}"])
    result = fixtures.docker([
        "exec", "--user", "10001:10001",
        "-e", f"IR_DOCKER_ARCHIVE_FIXTURE_ACTION={action}",
        "-e", "IR_DOCKER_ARCHIVE_FIXTURE_DATA_DIR=/data",
        "-e", f"IR_DOCKER_ARCHIVE_FIXTURE_SET_ID={set_id}",
        container, target, "-test.run", "^TestNFSAdoptionWriteFixture$", "-test.v",
    ])
    require("--- PASS: TestNFSAdoptionWriteFixture" in result.stdout, "new-write fixture did not run")


@unittest.skipUnless(os.environ.get("IR_NFS_ADOPTION_ROOT"), "requires the isolated NFS adoption workflow")
class Adoption(unittest.TestCase):
    def test_product(self):
        require(os.environ.get("GITHUB_ACTIONS") == "true" and
                os.environ.get("IR_RUNNER_KIND") == "github-hosted" and
                os.environ.get("RUNNER_OS") == "Linux" and
                os.environ.get("GITHUB_REPOSITORY") == "integrated-recorder/core" and
                os.environ.get("GITHUB_REF") in ("refs/heads/feat/v0.2-nfs-adoption", "refs/heads/feat/v0.2-m0-foundation",
                                                "refs/heads/feat/seamless-recording-updates",
                                                "refs/heads/main", "refs/heads/feat/kerberos-storage", "refs/tags/v0.2.8"),
                "requires disposable Linux acceptance workflow")
        # Both the candidate and published installer must upgrade the preceding stable Host.
        prior, prior_sha = "v0.2.7", "f52dd25ad6506f47c45e22ec6f1a0eba94e3a266"
        sha = os.environ["GITHUB_SHA"]
        require(re.fullmatch(r"[0-9a-f]{40}", sha), "invalid candidate SHA")
        root = Path(os.environ["IR_NFS_ADOPTION_ROOT"])
        exported = Path(os.environ["IR_NFS_ADOPTION_EXPORT"])
        client = Path(os.environ["IR_NFS_ADOPTION_CLIENT"])
        require(root.parent == Path("/tmp") and root.name.startswith("ir-nfs-adoption.")
                and exported == root / "export" and client == root / "client", "invalid fixture paths")
        archive = client / "archive"
        app = root / "app"
        project = "ir-adoption-" + uuid.uuid4().hex[:12]
        state_volume = project + "-state"
        nfs_volume = project + "-nfs3"
        # Let the installer create its own empty bind and set the UID. It
        # deliberately never changes ownership on a pre-existing directory.
        initial_dir = root / "initial"
        container = project + "-candidate"
        network = project + "-hls"
        with mock.patch.object(install, "COMPOSE_PROJECT", project), mock.patch.object(install, "STATE_VOLUME", state_volume):
            try:
                args = install.cli_parser().parse_args([
                    "--version", prior, "--install-dir", str(app),
                    "--recordings-dir", str(initial_dir), "--disable-identity-network", "--disable-peer-ice",
                ])
                # Once 0.2.8 is published, the 0.2.7 Host otherwise discovers
                # it as soon as setup completes. Pin the baseline until we
                # exercise the installer. The live tests below explicitly
                # enable automatic updates against their signed local feed.
                with mock.patch.dict(os.environ, {"IR_APPLICATION_AUTO_UPDATE": "0"}):
                    install.install(args)
                meta = install.load_metadata(app / "deployment.json")
                require(meta["release"]["tag"] == prior and meta["state_volume"] == state_volume and
                        meta["release"]["commit"] == prior_sha,
                        "baseline is not the pinned official release")
                # Reproduce the existing Docker named volume before writing
                # the first recording. Inspect it through a separate mount.
                fixtures.docker(["volume", "create", "--driver", "local", "--opt", "type=nfs",
                    "--opt", "o=addr=127.0.0.1,vers=3,proto=tcp,mountproto=tcp,hard,nosuid,nodev,noexec",
                    "--opt", f"device=:{exported}/archive", nfs_volume])
                compose = app / "compose.yaml"
                install.run(install.compose_command(compose, "stop", "archiver"))
                text = compose.read_text()
                bind = install.archive_mount("/data/recordings", str(initial_dir), None)
                require(text.count(bind) == 1, "initial bind is ambiguous")
                text = text.replace(bind, install.archive_mount("/data/recordings", "", nfs_volume))
                compose.write_text(text.rstrip() + "\n" + install.external_archive(nfs_volume))
                install.run(install.compose_command(compose, "up", "-d", "--no-build", "--wait",
                                                    "--wait-timeout", "180", "archiver"))
                port, https_port = int(meta["port"]), int(meta["https_port"])
                baseline = fixtures.compose_container(app)
                inspect = json.loads(fixtures.docker(["inspect", baseline]).stdout)[0]
                require(any(m["Destination"] == "/data/recordings" and m.get("Name") == nfs_volume
                            for m in inspect["Mounts"]), "baseline archive volume missing")
                mounts = fixtures.docker(["exec", baseline, "sh", "-ec",
                    "grep ' /data/recordings ' /proc/self/mountinfo | grep ' - nfs ' | grep 'vers=3'"])
                require(mounts.returncode == 0, "baseline is not on NFSv3")
                owner = fixtures.bootstrap_and_capture_session(port)
                api(port, owner, "/api/setup/begin", "POST", {})
                probe = api(port, owner, "/api/setup/storage-test", "POST", {})
                require(probe.get("write_test") == "passed" and probe.get("durability_test") == "passed",
                        "baseline setup storage check failed")
                require(api(port, owner, "/api/setup/complete", "POST", {}).get("state") == "ready",
                        "baseline setup failed")
                original = api(port, owner, "/api/runtime/update")
                require(not original["automatic_update"]["enabled"] and
                        all(original[role]["version"] == prior[1:] and original[role]["commit"] == prior_sha
                            for role in ("host", "application", "active_control", "default_engine")),
                        "baseline Host and application must remain on the pinned predecessor")
                viewer_data = {"login": "nfs-viewer", "password": uuid.uuid4().hex}
                api(port, owner, "/api/users", "POST", {**viewer_data, "roles": ["viewer"]}, expected=201)
                viewer = fixtures.login_upgrade_viewer(port, viewer_data)
                fixtures.docker(["network", "create", "--internal", "--subnet", "192.31.196.248/29",
                                 "--gateway", "192.31.196.249", network])
                fixtures.docker(["network", "connect", network, baseline])
                captures = [record(port, owner, network, "Legacy NFS capture")]
                verify_capture(port, viewer, captures[0])
                browser(port, viewer, exported, "play", captures[0])
                original_set = active_set(baseline)
                fixtures.run_upgrade_archive_fixture(self, baseline, "create", original_set)
                fixtures.check_upgrade_vod(self, port, viewer)
                original_hashes = hashes(archive)
                print(f"Official Core {prior} archive on Docker NFSv3 volume, hashed files", len(original_hashes), flush=True)
                image = "ir-nfs-adoption:" + sha
                published = (os.environ.get("GITHUB_EVENT_NAME") == "workflow_dispatch" and
                             os.environ["GITHUB_REF"] == "refs/tags/v0.2.8")
                if published:
                    # After publication require real release resolution and the
                    # installer-produced image. Never fall back to a local tag.
                    fixtures.docker(["network", "disconnect", network, baseline])
                    install.install(install.cli_parser().parse_args([
                        "--install-dir", str(app), "--upgrade", "--version", "v0.2.8",
                    ]))
                    current = install.load_metadata(app / "deployment.json")
                    require(current["release"]["tag"] == "v0.2.8" and current["release"]["commit"] == sha
                            and current["release"]["manifest_identity_checked"] is True
                            and current["recordings_volume"] == nfs_volume and current["state_volume"] == state_volume
                            and not (app / "deployment.pending.json").exists()
                            and not current.get("install_commit_id")
                            and not current.get("bundle_upgrade_from")
                            and not current.get("upgrade_bundled_local"), "published upgrade identity")
                    require("IR_INSTALL_COMMIT_ID" not in (app / "compose.yaml").read_text(),
                            "installer receipt was not removed from committed Compose")
                    live = fixtures.compose_container(app)
                    details = json.loads(fixtures.docker(["inspect", live]).stdout)[0]
                    image = details["Image"]
                    require(re.fullmatch("sha256:[0-9a-f]{64}", image), "expected immutable installed image ID")
                    require(any(m["Destination"] == "/data/recordings" and m.get("Name") == nfs_volume
                                for m in details["Mounts"]), "installer changed the named archive volume")
                    require(api(port, owner, "/api/runtime/update")["host"]["commit"] == sha,
                            "unexpected upgraded Host")
                    require(hashes(archive) == original_hashes, "published upgrade changed archive bytes")
                    verify_capture(port, viewer, captures[0])
                    fixtures.check_upgrade_vod(self, port, viewer)
                    print(f"Official {prior} to published v0.2.8 installer PASS", sha, image, flush=True)
                # Use loopback in this disposable VM so the direct provider
                # can reach the same kernel server without exposing it.
                install.run(install.compose_command(app / "compose.yaml", "stop", "archiver"))

                env = [
                    "ADDR=127.0.0.1:" + str(port), "DATA_DIR=/data", "ADAPTER_DIR=/external-adapters",
                    "IR_HTTP_PUBLIC_PORT=" + str(port), "IR_HTTPS_LISTEN_ADDR=127.0.0.1:" + str(https_port),
                    "IR_HTTPS_PUBLIC_PORT=" + str(https_port), "COOKIE_SECURE=0",
                    "IR_ALLOW_OPERATOR_PLUGINS=0",
                ]
                if not published:
                    env.extend([
                        "IR_IMAGE_BUNDLE_UPGRADE_FROM_VERSION=" + meta["release"]["version"],
                        "IR_IMAGE_BUNDLE_UPGRADE_FROM_COMMIT=" + meta["release"]["commit"],
                        "IR_UPGRADE_BUNDLED_LOCAL=1",
                    ])

                def start(feed=None):
                    command = ["run", "-d", "--name", container, "--network", "host",
                               "--mount", f"type=volume,src={state_volume},dst=/data",
                               "--mount", f"type=volume,src={nfs_volume},dst=/data/recordings,volume-nocopy"]
                    if feed:
                        command.extend(["--mount", f"type=bind,src={feed},dst=/test-feed,readonly"])
                    for item in env:
                        command.extend(["-e", item])
                    command.append(image)
                    fixtures.docker(command)
                    wait_ready(port)
                    env[:] = [v for v in env if not v.startswith(("IR_IMAGE_BUNDLE_UPGRADE_", "IR_UPGRADE_BUNDLED_"))]
                    host = api(port, owner, "/api/runtime/update")["host"]
                    require(host["version"] == "0.2.8" and host["commit"] == sha, "candidate identity")
                    fixtures.docker(["exec", container, "sh", "-ec",
                        "grep ' /data/recordings ' /proc/self/mountinfo | grep ' - nfs ' | grep 'vers=3'"])

                def stop():
                    fixtures.docker(["stop", "-t", "60", container])
                    fixtures.docker(["rm", container])

                new_written = False
                stream_id = None

                def verify(expected_provider, set_id):
                    primary = api(port, owner, "/api/runtime/storage/provider")["primary"]
                    require(primary.get("provider_id") == expected_provider and primary["state"] == "ready",
                            "unexpected active storage provider")
                    require(active_set(container) == set_id, "active generation pin differs")
                    require(api(port, owner, "/api/restored-archives").get("restored_archives") == [],
                            "unexpected restored archive list without replication")
                    require(api(port, owner, "/api/retention/candidates").get("enabled") is False,
                            "retention must remain disabled")
                    require(api(port, owner, "/api/watches").get("items") == [], "unexpected watch list")
                    if expected_provider == "nfs":
                        fs = os.statvfs(archive)
                        capacity = api(port, owner, "/api/system/storage")
                        require(capacity.get("capacity_known") and
                                abs(capacity["filesystem_total_bytes"] - fs.f_blocks * fs.f_frsize) <= fs.f_frsize,
                                "NFS FSSTAT differs from independent kernel mount")
                    require(hashes(archive) == original_hashes, "archive bytes or file inventory changed")
                    fixtures.run_upgrade_archive_fixture(self, container, "verify", set_id)
                    fixtures.check_upgrade_vod(self, port, viewer)
                    for rid in captures:
                        verify_capture(port, viewer, rid)
                    if stream_id:
                        verify_original(port, owner, stream_id)
                    if new_written:
                        write_fixture(container, "verify", set_id)

                start()
                require(hashes(archive) == original_hashes, "candidate changed baseline archive bytes")
                # The image initially keeps the prior adapter pins. Wait for
                # the Host to reconcile its new bundled source before recording.
                for _ in range(90):
                    adapters = api(port, owner, "/api/adapters")
                    if any(d.get("id") == "hls" and d.get("version") == "0.2.8" and
                           {"hls", "stream", "packet_stream", "mpegts"}.issubset(d.get("media_types", []))
                           for d in (entry.get("descriptor") or {} for entry in adapters)):
                        break
                    time.sleep(1)
                else:
                    raise AssertionError("bundled direct source did not advance to 0.2.8")
                plugins = api(port, owner, "/api/runtime/plugins/refresh", "POST", {})
                nfs = next((p for p in plugins["plugins"] if p["id"] == "nfs"), None)
                require(nfs and nfs["type"] == "storage" and nfs["available_version"] == "0.2.0",
                        "official NFS 0.2.0 is not available")
                plugins = api(port, owner, "/api/runtime/plugins/nfs/install", "POST", {})
                nfs = next(p for p in plugins["plugins"] if p["id"] == "nfs")
                require(nfs["installed_version"] == "0.2.0" and nfs["trust"]["provenance"] == "registry" and
                        nfs["trust"]["authority"] == "official" and nfs["trust"]["publisher"] == "first_party" and
                        nfs["trust"]["reviewed"] is True,
                        "NFS provider did not install from the official registry")

                prefix = "/api/runtime/storage/instances"
                instances = api(port, owner, prefix)
                local = next(i for i in instances if i["provider_id"] == "local" and i["active"])
                local_set = local["desired_set_id"]
                verify("local", local_set)

                def create(label, directory):
                    instance = api(port, owner, prefix, "POST", {
                        "display_name": label, "provider_id": "nfs",
                        "values": {"server": "127.0.0.1", "export": str(exported), "directory": directory},
                        "secrets": {},
                    })
                    path = prefix + "/" + instance["id"]
                    api(port, owner, path + "/probe", "POST", {})
                    return instance, path

                wrong, wrong_path = create("Unrelated archive", "unrelated")
                api(port, owner, wrong_path + "/adopt", "POST", {
                    "expected_set_id": wrong["desired_set_id"], "confirm_same_archive": True,
                }, expected=409)
                require(active_set(container) == local_set, "unrelated target changed active generation")
                target = browser(port, owner, exported, "create")
                path = prefix + "/" + target["id"]
                api(port, owner, path + "/activate", "POST", {}, expected=409)
                api(port, owner, path + "/adopt", "POST", {
                    "expected_set_id": "0" * 64, "confirm_same_archive": True,
                }, expected=409)
                browser(port, owner, exported, "adopt", target["id"])
                adopted_id = fixtures.active_generation(container)[0]["active_generation_id"]
                api(port, owner, path + "/adopt", "POST", {
                    "expected_set_id": target["desired_set_id"], "confirm_same_archive": True,
                })
                require(fixtures.active_generation(container)[0]["active_generation_id"] == adopted_id,
                        "idempotent retry created a generation")
                verify("nfs", target["desired_set_id"])
                browser(port, viewer, exported, "play", captures[0])
                captures.append(record(port, owner, network, "Direct NFS capture"))
                stream_id = record(port, owner, network, "Direct byte stream", stream=True)
                write_fixture(container, "create", target["desired_set_id"])
                after_write = hashes(archive)
                require(all(after_write.get(path) == digest for path, digest in original_hashes.items()),
                        "NFS write changed the original archive")
                require(len(after_write) > len(original_hashes), "NFS write created no archive files")
                original_hashes = after_write
                new_written = True
                verify("nfs", target["desired_set_id"])
                stop()
                start()
                verify("nfs", target["desired_set_id"])
                require(fixtures.active_generation(container)[0]["active_generation_id"] == adopted_id,
                        "restart changed the adopted generation")
                browser(port, viewer, exported, "play", captures[1])
                api(port, owner, prefix + "/" + local["id"] + "/adopt", "POST", {
                    "expected_set_id": local_set, "confirm_same_archive": True,
                })
                verify("local", local_set)
                stop()
                start()
                verify("local", local_set)
                for rid in captures:
                    browser(port, viewer, exported, "play", rid)
                print("Archive files verified before and after new writes:", len(after_write), flush=True)
                print("Official NFSv3 adoption, restart, reverse adoption and VOD PASS", flush=True)

                # Wiring the disposable trust root requires a cold start. Neither
                # of the following live transitions restarts the container.
                import ci_live_nfs as live
                stop()
                live.prepare(root)
                feed = root / "live-feed"
                # Rehearse the signed Chrome gate on the actual preceding Host.
                # Keep this extra installation separate from both the legacy
                # archive and the primary candidate's durable state.
                from ci_signed_nfs import exercise_web_upgrade
                web_volume = project + "-web-nfs3"
                fixtures.docker(["volume", "create", "--driver", "local", "--opt", "type=nfs",
                    "--opt", "o=addr=127.0.0.1,vers=3,proto=tcp,mountproto=tcp,hard,nosuid,nodev,noexec",
                    "--opt", f"device=:{exported}/web", web_volume])
                try:
                    bundle = feed / "0.2.8"
                    exercise_web_upgrade(web_volume, inspect["Image"], bundle,
                                         (bundle / "release-trust.json").read_text().strip(),
                                         "0.2.7", prior_sha, "0.2.8", sha, root, network)
                finally:
                    fixtures.docker(["volume", "rm", web_volume])

                env.extend([
                    "IR_RELEASE_BUNDLE_DIR=/test-feed/current",
                    "IR_RELEASE_TRUSTED_KEYS_JSON=" + (feed / "0.2.9/release-trust.json").read_text().strip(),
                    "IR_APPLICATION_AUTO_UPDATE=1", "IR_APPLICATION_AUTO_UPDATE_INTERVAL_SECONDS=2",
                ])
                start(feed)
                host_identity = live.identity(container)
                local_media = live.exercise(root, container, port, owner, network, "local", "0.2.9")
                api(port, owner, path + "/adopt", "POST", {
                    "expected_set_id": target["desired_set_id"], "confirm_same_archive": True,
                })
                nfs_media = live.exercise(root, container, port, owner, network, "nfs", "0.2.10")
                require(live.identity(container) == host_identity, "Docker restarted between updates")
                updated = live.pins(container)
                committed = hashes(archive)
                require(all(committed.get(key) == digest for key, digest in original_hashes.items()),
                        "live update modified pre-existing archive objects")
                stop()
                start(feed)
                require(live.pins(container) == updated, "restart changed final application or plugin pins")
                for media in (local_media, nfs_media):
                    live.verify(port, owner, *media)
                require(hashes(archive) == committed, "restart changed recorded bytes")
                print("NFSv3 live updates, cold restart and authenticated readback PASS", sha, flush=True)
            finally:
                fixtures.docker(["rm", "-f", container], check=False)
                compose = app / "compose.yaml"
                if compose.exists():
                    install.run(install.compose_command(compose, "down", "--remove-orphans"), check=False)
                fixtures.docker(["network", "rm", network], check=False)
                fixtures.docker(["volume", "rm", state_volume], check=False)
                fixtures.docker(["volume", "rm", nfs_volume], check=False)


if __name__ == "__main__":
    unittest.main()
