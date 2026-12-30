#!/usr/bin/python3
"""Published NFS provider, isolated KDC and the real Host, Engine and web UI."""

import contextlib
import hashlib
import http.cookies
import http.server
import json
import os
from pathlib import Path
import re
import socket
import ssl
import subprocess
import sys
import threading
import time
import urllib.request
import uuid

PREFIX = "/api/runtime/storage/instances"
SOURCE = "192.31.196.249"


def check(ok, label):
    if not ok:
        raise AssertionError(label)


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@contextlib.contextmanager
def host(stage, *, handoff=False):
    state = stage / "state"
    command = [stage / "bin/runtime-host"]
    if handoff:
        state /= "handoff"
        state.mkdir(mode=0o700)
        command = [stage / "bin/live.test", "-test.run=^TestKerberosHandoffHost$", "-test.timeout=5m"]
    port, tls = free_port(), free_port()
    while tls == port:
        tls = free_port()
    env = {
        "PATH": "/usr/local/bin:/usr/bin:/bin", "HOME": str(state), "DATA_DIR": str(state),
        "ADDR": f"127.0.0.1:{port}", "IR_HTTP_PUBLIC_PORT": str(port),
        "IR_HTTPS_LISTEN_ADDR": f"127.0.0.1:{tls}", "IR_HTTPS_PUBLIC_PORT": str(tls),
        "ADAPTER_DIR": str(state / "external-adapters"), "COOKIE_SECURE": "0",
        "IR_STORAGE_LOCAL_PLUGIN": str(stage / "bin/storage-local"),
        "IR_APPLICATION_AUTO_UPDATE": "0",
    }
    if handoff:
        env["IR_NFS_HANDOFF_LAB"] = "1"
    with (state / "lab.log").open("ab") as log:
        proc = subprocess.Popen(command, cwd=state, env=env, stdout=log, stderr=log)
    try:
        for _ in range(100):
            check(proc.poll() is None, "host startup")
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/setup/status", timeout=2) as res:
                    if res.status == 200:
                        break
            except OSError:
                time.sleep(0.5)
        else:
            raise AssertionError("host readiness")
        yield port, tls
        check(proc.poll() is None, "host exited during test")
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                code = proc.wait(timeout=45)
                check(not handoff or code == 0, "handoff Host shutdown")
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise


def setup_host(fixture, port, expected_version):
    origin = f"http://127.0.0.1:{port}"
    req = urllib.request.Request(origin + "/api/auth/bootstrap", method="POST",
                                 headers={"Content-Type": "application/json", "Origin": origin},
                                 data=json.dumps({"login": "lab-owner", "password": uuid.uuid4().hex}).encode())
    jar = http.cookies.SimpleCookie()
    with urllib.request.urlopen(req, timeout=30) as resp:
        check(json.load(resp)["authenticated"], "owner setup")
        for header in resp.headers.get_all("Set-Cookie", []):
            jar.load(header)
    owner = f"ir_session={jar['ir_session'].value}; ir_csrf={jar['ir_csrf'].value}"
    for endpoint in ("begin", "storage-test", "complete"):
        fixture.api(port, owner, "/api/setup/" + endpoint, "POST", {})
    fixture.api(port, owner, "/api/runtime/plugins/refresh", "POST", {})
    status = fixture.api(port, owner, "/api/runtime/plugins/nfs/install", "POST", {})
    item = next(p for p in status["plugins"] if p["id"] == "nfs")
    check(item["installed_version"] == expected_version and item["trust"]["authority"] == "official" and
          item["trust"]["publisher"] == "first_party" and item["trust"]["reviewed"], "official provider")
    return owner


def install(stage, fixture, cookie_path):
    # Provision the disposable instance using the unmodified official Registry
    # before mounting the NFS shares or creating any Kerberos credentials.
    check("IR_NFS_PASSWORD_FILE" not in os.environ and not cookie_path.exists(), "online setup guard")
    with host(stage) as (port, _):
        owner = setup_host(fixture, port, "0.2.1")
        cookie_path.write_text(owner)
    print("Installed the published first-party NFS 0.2.1 through the official Registry", flush=True)


def capture(fixture, port, owner, *, handoff=None):
    class Stream(fixture.TestStream):
        pass
    if handoff:
        Stream.playlist = Stream.playlist.split(b"#EXTINF:1,\nsegment01", 1)[0]
    with http.server.ThreadingHTTPServer((SOURCE, 0), Stream) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            result = fixture.api(port, owner, "/api/recordings", "POST", {
                "adapter_id": "hls", "title": "NFS lab " + uuid.uuid4().hex, "preview_mode": "disabled",
                "input": {"manifest_url": f"http://{SOURCE}:{server.server_port}/live.m3u8"},
            }, expected=201)
            rid = result["id"]
            check(re.fullmatch("[0-9a-f]{32}", rid), "recording identifier")
            if handoff:
                handoff(rid, Stream)
                Stream.playlist = fixture.TestStream.playlist
            for _ in range(120):
                state = fixture.api(port, owner, "/api/recordings/" + rid)["state"]
                if state == "completed":
                    fixture.verify_capture(port, owner, rid)
                    return rid
                check(state == "recording", "recording state")
                time.sleep(0.5)
            raise AssertionError("recording timeout")
        finally:
            server.shutdown()
            thread.join(5)


def hashes(root):
    result = {}
    for path in root.rglob("*"):
        check(not path.is_symlink(), "archive symlink")
        if path.is_file():
            result[str(path.relative_to(root))] = hashlib.sha256(path.read_bytes()).digest()
    check(result, "nonempty archive")
    return result


def assert_capacity(api, root):
    stats = os.statvfs(root)
    for _ in range(5):
        pool = api("/api/storage/pools")["items"][0]
        if pool["capacity_known"]:
            capacity = pool["capacity"]
            check(capacity["total_bytes"] == stats.f_blocks * stats.f_frsize and
                  0 < capacity["available_bytes"] <= capacity["total_bytes"], "NFS filesystem capacity")
            print("Capacity matched the independent kernel filesystem total", flush=True)
            return
        time.sleep(2.1)
    raise AssertionError("NFS capacity unavailable")


def live_upgrade(stage, fixture, password):
    """Offer a real update after the first committed segment, with no update API calls."""
    from ci_live_nfs import no_gaps

    state = stage / "state/handoff"
    runtime = state / "runtime"

    def api(*args):
        result = fixture.api(tls, owner, *args, tls_context=trust)
        check(password not in json.dumps(result), "handoff credential in response")
        return result

    def transfer(rid, stream):
        path = runtime / "recording-owners" / (rid + ".json")

        def wait_for(label, condition):
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                detail = api("/api/recordings/" + rid)
                check(detail["state"] == "recording" and no_gaps(detail), "continuous recording")
                if condition(detail["segment_count"]):
                    return
                time.sleep(.35)
            raise AssertionError(label)

        def writer():
            entry = json.loads(path.read_text())
            check(entry["recording_id"] == rid, "owner identity")
            return entry["engine_generation"], entry["epoch"]

        def active():
            return json.loads((runtime / "state/generations.json").read_text())["active_generation_id"]

        wait_for("first segment", lambda count: count == 1)
        previous, epoch = writer()
        check(previous == active() and api("/api/runtime/storage/provider")["primary"]["version"] == "0.2.0",
              "initial provider pin")
        (state / ".offer").touch(exist_ok=False)
        wait_for("automatic update", lambda _: active() != previous)
        target = active()
        stream.playlist = fixture.TestStream.playlist.split(b"#EXTINF:1,\nsegment02", 1)[0]
        wait_for("writer handoff", lambda count: count == 2 and writer() == (target, epoch + 1))
        primary = api("/api/runtime/storage/provider")["primary"]
        check(primary["version"] == "0.2.1" and primary["instance_id"] == instance["id"],
              "automatic promotion on same storage")

    with host(stage, handoff=True) as (port, tls):
        owner = setup_host(fixture, port, "0.2.0")
        enabled = fixture.api(port, owner, "/api/runtime/https", "PUT",
                              {"hosts": ["127.0.0.1"], "redirect_http": False})
        check(enabled["listening"] and enabled["certificate_ready"], "handoff Host HTTPS")
        cert = json.loads((state / "security/https.json").read_text())["certificate_pem"]
        trust = ssl.create_default_context(cadata=cert)
        instance = api(PREFIX, "POST", {"display_name": "Handoff", "provider_id": "nfs", "values": {
            "version": "4.1", "security": "krb5p", "server": os.environ["IR_NFS_SERVER"],
            "export": os.environ["IR_NFS_STRICT_EXPORT"], "kdc": os.environ["IR_NFS_KDC"],
            "username": os.environ["IR_NFS_PRINCIPAL"],
        }, "secrets": {"password": password}})
        path = PREFIX + "/" + instance["id"]
        api(path + "/probe", "POST", {})
        api(path + "/activate", "POST", {})
        rid = capture(fixture, port, owner, handoff=transfer)
        final = api("/api/recordings/" + rid)
        check(final["segment_count"] == 3 and no_gaps(final), "terminal gap check")
    check(password.encode() not in (state / "lab.log").read_bytes(), "handoff credential in log")
    print("NFSv4.1 krb5p HLS automatic provider 0.2.0 to 0.2.1, epoch +1, no gaps and byte-exact VOD passed", flush=True)


def exercise(stage, fixture, cookie_path):
    root = Path(os.environ["IR_NFS_LAB_ROOT"])
    mount = Path(os.environ["IR_NFS_MOUNT"])
    check(re.fullmatch(r"/tmp/ir-nfsv4\.[A-Za-z0-9]{8}", str(root)) and
          mount == root / "client" and mount.is_mount() and socket.if_nameindex() == [(1, "lo")],
          "isolated kernel mount")
    password = (root / "password").read_text().rstrip("\n")
    owner = cookie_path.read_text()
    cookie_path.unlink()
    check(password and owner, "ephemeral credentials")
    exported = str(root / "pseudo/export")
    node = (stage / "bin/node-path").read_text().strip()

    def trust_host():
        cert = json.loads((stage / "state/security/https.json").read_text())["certificate_pem"]
        return ssl.create_default_context(cadata=cert)

    def api(*args, **kwargs):
        result = fixture.api(tls, owner, *args, tls_context=tls_context, **kwargs)
        check(password not in json.dumps(result), "credential in response")
        return result

    def browser(script, **opts):
        env = dict(os.environ, HOME=str(stage / "state"), IR_TEST_COOKIE=owner,
                   IR_TEST_ORIGIN=f"https://127.0.0.1:{tls}", IR_TEST_CORE_DIR=str(stage / "core"),
                   PLAYWRIGHT_BROWSERS_PATH=str(stage / "bin/browsers"), **opts)
        subprocess.run([node, script], env=env, check=True, timeout=360)

    def primary():
        return api("/api/runtime/storage/provider")["primary"]["instance_id"]

    def create(name, values, secrets):
        item = api(PREFIX, "POST", {"display_name": name, "provider_id": "nfs",
                                   "values": values, "secrets": secrets})
        path = PREFIX + "/" + item["id"]
        api(path + "/probe", "POST", {})
        return item, path

    def adopt(item, expected=200):
        return api(PREFIX + "/" + item["id"] + "/adopt", "POST", {
            "expected_set_id": item["desired_set_id"], "confirm_same_archive": True,
        }, expected=expected)

    with host(stage) as (port, tls):
        fixture.api(port, owner, PREFIX, "POST", {"display_name": "HTTP denied", "provider_id": "nfs",
                    "values": {}, "secrets": {"password": "dummy"}}, expected=403)
        enabled = fixture.api(port, owner, "/api/runtime/https", "PUT",
                              {"hosts": ["127.0.0.1"], "redirect_http": False})
        check(enabled["listening"] and enabled["certificate_ready"], "self-signed Host HTTPS")
        tls_context = trust_host()
        browser(stage / "scripts/test-nfs-v4-ui.mjs")
        strict = next(item for item in api(PREFIX) if item["active"])
        assert_capacity(api, root / "pseudo/strict")
        v3, v3_path = create("NFSv3 baseline", {"server": "127.0.0.1", "export": exported}, {})
        api(v3_path + "/activate", "POST", {})
        check(primary() == v3["id"], "v3 activation")
        original = capture(fixture, port, owner)
        before = hashes(mount)
        adopt(strict, expected=409)
        check(primary() == v3["id"], "rejection of unrelated Kerberos archive")
        v4, path = create("Existing NFS archive", {
            "version": "4.1", "security": "krb5p", "server": os.environ["IR_NFS_SERVER"],
            "export": os.environ["IR_NFS_EXPORT"], "kdc": os.environ["IR_NFS_KDC"],
            "username": os.environ["IR_NFS_PRINCIPAL"],
        }, {"password": password})
        api(path + "/config", "PUT", {"values": {"kdc": "other.invalid"}, "secrets": {}}, expected=409)
        check(api(path + "/config")["configured_secrets"] == ["password"], "secret presence")
        api(path + "/activate", "POST", {}, expected=409)
        browser(stage / "core/scripts/test-nfs-adoption.mjs", IR_TEST_NFS_EXPORT=exported,
                IR_TEST_NFS_STEP="adopt", IR_TEST_NFS_ID=v4["id"])
        check(primary() == v4["id"] and hashes(mount) == before, "v3 to Kerberos handoff")
        assert_capacity(api, mount)
        fixture.verify_capture(port, owner, original)
        recorded = capture(fixture, port, owner)
        after = hashes(mount)
        check(len(after) > len(before) and before.items() <= after.items(), "original archive unchanged")
        print("Browser NFSv3 to NFSv4.1 krb5p adoption, rejection of another root and HLS writes passed", flush=True)

    with host(stage) as (port, tls):
        tls_context = trust_host()
        check(primary() == v4["id"], "Kerberos restart")
        assert_capacity(api, mount)
        for rid in (original, recorded):
            fixture.verify_capture(port, owner, rid)
        adopt(v3)
        check(primary() == v3["id"] and hashes(mount) == after, "reverse adoption")
        adopt(v4, expected=409)  # confirmation was issued by the previous Host
        cleared = api(path + "/config", "PUT", {"values": {"security": "sys"}, "clear_secrets": ["password"]})
        check(not cleared["configured_secrets"] and not cleared["values"].get("username") and
              not cleared["values"].get("kdc"), "explicit reset to AUTH_SYS")
        api(path + "/probe", "POST", {})
        for rid in (original, recorded):
            fixture.verify_capture(port, owner, rid)
    check(password.encode() not in (stage / "state/lab.log").read_bytes(), "credential in log")
    print("Restart, private configuration, reverse adoption and byte-exact playback passed", flush=True)
    live_upgrade(stage, fixture, password)
    env = dict(os.environ, IR_NFS_PROVIDER=str(stage / "bin/provider"),
               IR_NFS_NEXT_PROVIDER=str(stage / "bin/next"))
    subprocess.run([stage / "bin/live.test", "-test.v", "-test.timeout=5m",
                    "-test.run=^TestKerberosStorageLiveUpgrade$"], env=env, check=True, timeout=325)


def main():
    mode, work = sys.argv[1:]
    stage = Path(work)
    check(os.getuid() == os.getgid() == 10001 and re.fullmatch(r"/tmp/ir-core-ui\.[A-Za-z0-9]{8}", work)
          and stage.is_dir() and stage.resolve() == stage, "disposable stage")
    os.umask(0o077)
    sys.path.insert(0, str(stage / "core/scripts"))
    import test_nfs_adoption as fixture
    cookie_path = stage / "state/.lab-session"
    {"install": install, "exercise": exercise}[mode](stage, fixture, cookie_path)


if __name__ == "__main__":
    try:
        main()
    except Exception as err:
        # Never render exception text, HTTP responses or process environments.
        import traceback
        frames = [(Path(line.filename).name, line.lineno) for line in traceback.extract_tb(err.__traceback__)]
        # Only include numeric status codes from the fixture's fixed diagnostic.
        status = re.search(r": HTTP ([0-9]{3}), expected ([0-9]{3})$", str(err)) if isinstance(err, AssertionError) else None
        print("NFS lab failure", type(err).__name__, status.groups() if status else getattr(err, "code", None),
              frames[-5:], file=sys.stderr)
        sys.exit(1)
