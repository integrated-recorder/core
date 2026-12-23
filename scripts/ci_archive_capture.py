"""Private HLS fixture and first-write probe on the performance runner."""
import http.client
import http.server
import os
import pathlib
import re
import subprocess
import sys
import threading
import time

from test_storage_provider_linux_acceptance import installed_api


class Source(http.server.BaseHTTPRequestHandler):
    media = (b"\x47\x40\x00\x10" + bytes(184)) * 16
    playlist = (b"#EXTM3U\n#EXT-X-TARGETDURATION:2\n#EXT-X-MEDIA-SEQUENCE:1\n"
                b"#EXTINF:2,\na.ts\n#EXTINF:2,\nb.ts\n#EXTINF:2,\nc.ts\n")

    def do_GET(self):
        value = self.playlist if self.path == "/index.m3u8" else self.media
        self.send_response(200)
        self.send_header("Content-Type", "application/vnd.apple.mpegurl" if self.path.endswith(".m3u8") else "video/mp2t")
        self.send_header("Content-Length", str(len(value)))
        self.end_headers()
        self.wfile.write(value)


if __name__ == "__main__":
    if os.getenv("GITHUB_ACTIONS") != "true" or os.getenv("IR_RUNNER_KIND") != "github-hosted":
        raise SystemExit("requires isolated runner")
    port, start, session, container = sys.argv[1:]
    owner = pathlib.Path(session).read_text()
    pathlib.Path(session).unlink()
    gateway = "192.31.196.249"
    networks = subprocess.check_output(["docker", "inspect", "-f",
                                        "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}", container],
                                       text=True).split()
    if not any(addr.startswith("192.31.196.25") for addr in networks):
        raise SystemExit("missing isolated HLS link")
    with http.server.ThreadingHTTPServer((gateway, 0), Source) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        value = installed_api(int(port), owner, "/api/recordings", "POST", {
            "adapter_id": "hls", "title": "NFS first capture", "preview_mode": "disabled",
            "input": {"manifest_url": f"http://{gateway}:{server.server_port}/index.m3u8"}})
        rid = value["id"]
        if not re.fullmatch("[0-9a-f]{32}", rid):
            raise SystemExit("unexpected recording id")
        print("first recording accepted seconds", round(time.monotonic()-float(start), 3))
        base = f"/api/recordings/{rid}"
        def read(path):
            conn = http.client.HTTPConnection("127.0.0.1", int(port), timeout=10)
            try:
                conn.request("GET", path, headers={"Cookie": owner})
                with conn.getresponse() as response:
                    return response.read(65536) if response.status == 200 else b""
            finally:
                conn.close()
        def check_segment(route):
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                lines = read(base + route + "tracks/main/playlist.m3u8").decode().splitlines()
                if any(line.startswith(base + "/play/segments/") and read(line) == Source.media for line in lines):
                    return
                time.sleep(.25)
            raise SystemExit("canonical segment did not round-trip via " + route)

        check_segment("/play/live/")
        print("first byte-exact live segment seconds", round(time.monotonic()-float(start), 3))
        installed_api(int(port), owner, base + "/stop", "POST", {})
        check_segment("/play/")
        print("byte-exact VOD after stop verified")
        server.shutdown()
