#!/usr/bin/env bash
# Disposable GitHub-hosted Linux only. Creates its own loopback NFS export.
set -euo pipefail
if [[ ${GITHUB_ACTIONS:-} != true || ${IR_RUNNER_KIND:-} != github-hosted ||
      ${RUNNER_OS:-} != Linux || ${GITHUB_REPOSITORY:-} != integrated-recorder/core ||
      $(uname -s) != Linux || ${GITHUB_REF:-} != refs/heads/feat/v0.2-m0-foundation ]]; then
  echo 'Requires the disposable Linux performance workflow' >&2
  exit 1
fi
if [[ -e /etc/nfs.conf.d/ir-local.conf ]] || grep -qs '^[^#[:space:]]' /etc/exports /etc/exports.d/*.exports ||
   systemctl is-active --quiet nfs-server; then
  echo 'Refusing to modify existing NFS configuration' >&2
  exit 1
fi
git rev-parse --verify 'refs/tags/v0.2.0^{commit}' >/dev/null
sudo apt-get update -qq
if ! modinfo nfsd >/dev/null 2>&1; then
  sudo apt-get install -y --no-install-recommends "linux-modules-extra-$(uname -r)"
fi
sudo modprobe nfsd
sudo modprobe nfs
root=$(mktemp -d /tmp/ir-perf.XXXXXXXX)
exported="$root/export"
prefix=$(basename "$root" | tr '[:upper:]' '[:lower:]')
volumes=()
keepers=()
containers=()
cleanup() {
  set +e
  for container in "${containers[@]}" "${keepers[@]}"; do docker rm -f "$container" >/dev/null 2>&1; done
  for volume in "${volumes[@]}"; do docker volume rm "$volume" >/dev/null 2>&1; done
  docker network rm "$prefix-hls" >/dev/null 2>&1
  sudo exportfs -u "127.0.0.1:$exported" 2>/dev/null
  sudo systemctl stop nfs-server
  mountpoint -q "$exported" && sudo umount "$exported"
  sudo rm -f /etc/nfs.conf.d/ir-local.conf
  sudo rm -rf "$root"
}
trap cleanup EXIT
sudo install -d /etc/nfs.conf.d
sudo tee /etc/nfs.conf.d/ir-local.conf >/dev/null <<'CONFIG'
[nfsd]
host=127.0.0.1
vers3=y
vers4=y
udp=n
CONFIG
sudo apt-get install -y --no-install-recommends nfs-kernel-server nfs-common
sudo install -d -m 0755 "$exported"
# Fixed-size backing store bounds the fixture and confines writes.
truncate -s 2G "$root/nfs.ext4"
mkfs.ext4 -q -b 4096 -m 0 -N 360000 "$root/nfs.ext4"
sudo mount -o loop,nodev,nosuid,noexec "$root/nfs.ext4" "$exported"
sudo systemctl start nfs-server
sudo exportfs -i -o rw,sync,root_squash,no_subtree_check,fsid=0 "127.0.0.1:$exported"

# Seed on the server backing filesystem. Both versions get identical archives.
sudo python3 - "$exported" <<'PY'
import json, os, pathlib, sys
base = pathlib.Path(sys.argv[1])
for version in ("baseline", "candidate"):
    root = base / version
    root.mkdir(mode=0o700)
    os.chown(root, 10001, 10001)
    for i in range(1, 129):
        rid = f"{i:032x}"
        directory = root / rid
        directory.mkdir(mode=0o700)
        os.chown(directory, 10001, 10001)
        doc = dict(format_version=2, archive_sealed=True, sharded_archive={}, id=rid, title=f"Fixture {i}", state="stopped",
                   created_at="2025-01-01T00:00:00Z", started_at="2025-01-01T00:00:00Z",
                   tracks={"main": {"id": "main", "segments": []}})
        (directory / "recording.json").write_text(json.dumps(doc))
        media = directory / "tracks" / "main"
        media.mkdir(parents=True)
        for n in range(256):
            (media / f"{n:08d}.m4s").write_bytes(b"fixture")
        # The server owns fixture writes; make them readable by the runtime UID.
        for path in [directory / "recording.json", directory / "tracks", media, *media.iterdir()]:
            os.chown(path, 10001, 10001)
PY

mkdir "$root/baseline-src" "$root/candidate-src"
git archive refs/tags/v0.2.0 | tar -x -C "$root/baseline-src"
git archive "$GITHUB_SHA" | tar -x -C "$root/candidate-src"
for version in baseline candidate; do
  sha="$GITHUB_SHA"
  identity="0.2.0-dev.g$sha"
  channel=prerelease
  if [[ $version == baseline ]]; then
    sha=$(git rev-parse 'v0.2.0^{commit}')
    [[ $sha == 46f5f4b092755bfd9bcc08e7f8b45bb40376c866 ]]
    identity=0.2.0
    channel=stable
  fi
  docker build --quiet --build-arg VERSION="$identity" --build-arg COMMIT="$sha" \
    --build-arg RELEASE_CHANNEL="$channel" --build-arg BUILD_TIME="$(git show -s --format=%cI "$sha")" \
    -t "$prefix-$version" "$root/$version-src"
  echo "$version $identity $sha"
done

metadata() {
  # Read server-side, so verification does not warm the NFS client cache.
  sudo python3 scripts/ci_archive_performance_metrics.py metadata "$1"
}
mountstats() {
  # The keeper pins the Docker volume mount in the host mount namespace.
  sudo cat /proc/self/mountstats | python3 scripts/ci_archive_performance_metrics.py stats "$1"
}
for version in baseline candidate; do
  metadata "$exported/$version" > "$root/$version-metadata-before.json"
  volume="$prefix-$version"
  docker volume create --driver local --opt type=nfs \
    --opt 'o=addr=127.0.0.1,vers=3,proto=tcp,mountproto=tcp,hard,nosuid,nodev,noexec' \
    --opt "device=:$exported/$version" "$volume" >/dev/null
  volumes+=("$volume")
  keeper="$prefix-keep-$version"
  docker run -d --name "$keeper" --network none --entrypoint /bin/sleep \
    --mount "type=volume,src=$volume,dst=/archive,volume-nocopy" "$prefix-$version" 3600 >/dev/null
  keepers+=("$keeper")
  mountpoint=$(docker volume inspect -f '{{.Mountpoint}}' "$volume")
  data="$root/$version-data"
  sudo install -d -m 0750 -o 10001 -g 10001 "$data"
  container="$prefix-run-$version"
  containers+=("$container")
  # Baseline has a hard ceiling so a pathological scan cannot run indefinitely.
  limit=120
  [[ $version == candidate ]] && limit=90
  started=$(python3 -c 'import time; print(time.monotonic())')
  docker run -d --name "$container" -p 127.0.0.1::8080 \
    --mount "type=bind,src=$data,dst=/data" \
    --mount "type=volume,src=$volume,dst=/data/recordings,volume-nocopy" \
    "$prefix-$version" >/dev/null
  port=$(docker port "$container" 8080/tcp | sed 's/.*://')
  python3 scripts/ci_archive_performance_metrics.py wait "$port" "$started" "$limit" "$container"
  # Fresh setup starts a passive engine. Measure only installed cold recovery.
  PYTHONPATH=scripts python3 - "$port" "$root/$version-session" <<'PYSETUP'
import sys
from test_storage_provider_linux_acceptance import bootstrap_and_capture_session, installed_api
port = int(sys.argv[1])
owner = bootstrap_and_capture_session(port)
import os
with os.fdopen(os.open(sys.argv[2], os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
    f.write(owner)
for op in ("begin", "storage-test", "complete"):
    result = installed_api(port, owner, "/api/setup/" + op, "POST", {})
if result.get("state") != "ready":
    raise SystemExit("setup incomplete")
PYSETUP
  docker stop -t 20 "$container" >/dev/null
  mountstats "$mountpoint" > "$root/$version-before.json"
  started=$(python3 -c 'import time; print(time.monotonic())')
  docker start "$container" >/dev/null
  port=$(docker port "$container" 8080/tcp | sed 's/.*://')
  echo "Installed recovery: $version"
  if ! python3 scripts/ci_archive_performance_metrics.py wait "$port" "$started" "$limit" "$container"; then
    docker inspect -f 'state={{.State.Status}} exit={{.State.ExitCode}}' "$container"
    [[ $version == baseline ]] || exit 1
    echo 'Baseline exceeded readiness ceiling'
    docker kill "$container" >/dev/null 2>&1 || true
  fi
  if [[ $version == candidate ]]; then
    python3 - "$started" "$port" <<'PYUI'
import json,sys,time,urllib.request
start = float(sys.argv[1])
elapsed = time.monotonic() - start
if elapsed > 10:
    raise SystemExit(f"cold readiness exceeded 10s: {elapsed:.3f}")
base = "http://127.0.0.1:" + sys.argv[2]
with urllib.request.urlopen(base + "/api/setup/status", timeout=5) as response:
    if json.load(response)["state"] != "ready":
        raise SystemExit("unexpected installation state")
with urllib.request.urlopen(urllib.request.Request(base + "/login", headers={"Accept":"text/html"}), timeout=5) as response:
    if response.status != 200 or response.headers.get_content_type() != "text/html":
        raise SystemExit("no browser UI")
print("installed login page available at", round(time.monotonic()-start,3))
PYUI
    docker exec "$container" sh -c 'cat /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/memory.peak' | grep -E '^(usage_usec |[0-9]+$)'
  fi
  mountstats "$mountpoint" > "$root/$version-after.json"
  python3 scripts/ci_archive_performance_metrics.py delta "$root/$version-before.json" "$root/$version-after.json"
  if [[ $(docker inspect -f '{{.State.Running}}' "$container") == true ]]; then
    # One warm baseline restart and ten candidate restarts. Stop before timing
    # each start so the metric excludes shutdown latency.
    repeats=1
    [[ $version == candidate ]] && repeats=10
    for iteration in $(seq 1 "$repeats"); do
      docker stop -t 20 "$container" >/dev/null
      started=$(python3 -c 'import time; print(time.monotonic())')
      docker start "$container" >/dev/null
      port=$(docker port "$container" 8080/tcp | sed 's/.*://')
      echo "$version warm restart $iteration"
      python3 scripts/ci_archive_performance_metrics.py wait "$port" "$started" 90 "$container"
    done
    mountstats "$mountpoint" > "$root/$version-restarts.json"
    python3 scripts/ci_archive_performance_metrics.py delta "$root/$version-after.json" "$root/$version-restarts.json"
  fi
  metadata "$exported/$version" > "$root/$version-metadata-after.json"
  cmp "$root/$version-metadata-before.json" "$root/$version-metadata-after.json"
  cat "$root/$version-metadata-after.json"
  if [[ $version == candidate ]]; then
    # Separate from timed reads: time a fresh process with the original session.
    # The production source policy rejects private/loopback targets. Use an
    # internal-only synthetic public-unicast link, with the gateway owned by
    # this ephemeral runner. The fixture never uses an external source.
    docker network create --internal --subnet 192.31.196.248/29 --gateway 192.31.196.249 "$prefix-hls" >/dev/null
    docker network connect "$prefix-hls" "$container"
    docker stop -t 20 "$container" >/dev/null
    started=$(python3 -c 'import time; print(time.monotonic())')
    docker start "$container" >/dev/null
    port=$(docker port "$container" 8080/tcp | sed 's/.*://')
    python3 scripts/ci_archive_performance_metrics.py wait "$port" "$started" 90 "$container"
    python3 scripts/ci_archive_capture.py "$port" "$started" "$root/$version-session" "$container"
    # Interrupt only this disposable VM's loopback NFSv3 flow. An uncached
    # lookup on a hard mount must wait for service, then return the right bytes.
    sudo sh -c 'echo restored > "$1/outage-check"' sh "$exported/$version"
    (
      rule=(-o lo -d 127.0.0.1 -p tcp --dport 2049 -j DROP)
      sudo iptables -I OUTPUT "${rule[@]}"
      trap 'sudo iptables -D OUTPUT "${rule[@]}"' EXIT
      timeout 110 docker exec "$container" cat /data/recordings/outage-check >"$root/readback" &
      lookup=$!
      sleep 3
      kill -0 "$lookup"
      sudo iptables -D OUTPUT "${rule[@]}"
      trap - EXIT
      wait "$lookup"
      grep -qx restored "$root/readback"
    )
    echo "hard mount lookup recovered after loopback interruption"
  fi
  docker rm -f "$container" >/dev/null
  if [[ $version == baseline ]]; then
    # Recover the same state after the original Host failed or shut down.
    patched="$prefix-from-baseline"
    containers+=("$patched")
    started=$(python3 -c 'import time; print(time.monotonic())')
    docker run -d --name "$patched" -p 127.0.0.1::8080 \
      -e IR_IMAGE_BUNDLE_UPGRADE_FROM_COMMIT=46f5f4b092755bfd9bcc08e7f8b45bb40376c866 \
      -e IR_IMAGE_BUNDLE_UPGRADE_FROM_VERSION=0.2.0 -e IR_UPGRADE_BUNDLED_LOCAL=1 \
      --mount "type=bind,src=$data,dst=/data" \
      --mount "type=volume,src=$volume,dst=/data/recordings,volume-nocopy" \
      "$prefix-candidate" >/dev/null
    port=$(docker port "$patched" 8080/tcp | sed 's/.*://')
    python3 scripts/ci_archive_performance_metrics.py wait "$port" "$started" 90 "$patched"
    docker exec "$patched" cat /data/runtime/state/generations.json | python3 -c '
import json, os, sys
s=json.load(sys.stdin)
a=s["generations"][s["active_generation_id"]]
assert a["state"]=="active" and a["commit"]==os.environ["GITHUB_SHA"]
print("Recovered active candidate",a["commit"])'
    metadata "$exported/baseline" > "$root/recovered.json"
    cmp "$root/baseline-metadata-before.json" "$root/recovered.json"
    docker rm -f "$patched" >/dev/null
  fi
  docker rm -f "$keeper" >/dev/null
done

python3 - "$root" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
def count(v):
    def read(s):
        return json.loads((root / (v + "-" + s + ".json")).read_text())["GETATTR"]
    return read("after") - read("before")
if not (0 < count("candidate") * 100 <= count("baseline")):
    raise SystemExit("GETATTR reduction below 99% on fixed media fixture")
PY

# Use the same reader harness on both implementations. The old client has
# no root projection, so compile its ordinary List call with no hint.
for version in baseline candidate; do
  src="$root/$version-src"
  cp scripts/ci_archive_scale.go "$src/measure.go"
  if [[ $version == baseline ]]; then
    sed -i '/ctx = storageproto.WithRecordingRoots(ctx)/d' "$src/measure.go"
  fi
  (cd "$src" && CGO_ENABLED=0 go build -o "$root/$version-reader" measure.go)
done
sudo install -d -o 10001 -g 10001 -m 0700 "$exported/scale"
for fs in local nfs3; do
  volume="$prefix-scale-$fs"
  volumes+=("$volume")
  copy_option=",volume-nocopy"
  if [[ $fs == local ]]; then
    copy_option=""
    docker volume create "$volume" >/dev/null
  else
    docker volume create --driver local --opt type=nfs       --opt 'o=addr=127.0.0.1,vers=3,proto=tcp,mountproto=tcp,hard,nosuid,nodev,noexec'       --opt "device=:$exported/scale" "$volume" >/dev/null
  fi
  keeper="$prefix-hold-$fs"
  keepers+=("$keeper")
  docker run -d --name "$keeper" --network none --entrypoint /bin/sleep     --mount "type=volume,src=$volume,dst=/data$copy_option" "$prefix-candidate" 3600 >/dev/null
  reader() {
    docker run --rm --user 10001:10001 --network none -e IR_SCALE_FIXTURE=1 -e IR_SCALE_FS="$fs"       --mount "type=volume,src=$volume,dst=/data,volume-nocopy"       --mount "type=bind,src=$root/$1-reader,dst=/reader,readonly"       --entrypoint /reader "$prefix-candidate" "$2" "$3" "$prev"
  }
  echo "Scale sweep $fs"
  prev=0
  for n in 0 100 1000 10000 100000; do
    if [[ $fs == nfs3 ]]; then
      # Populate locally on the backing export, never benchmark network writes.
      sudo python3 - "$exported/scale/scale" "$prev" "$n" <<'PYSEED'
import os, pathlib, sys
root = pathlib.Path(sys.argv[1])
if int(sys.argv[3]) == 0:
    root.mkdir(mode=0o700)
    os.chown(root,10001,10001)
for i in range(int(sys.argv[2]),int(sys.argv[3])):
    d = root / f"{i:032x}"
    d.mkdir(mode=0o700)
    (d / "recording.json").write_bytes(b"{}")
    os.chown(d,10001,10001)
    os.chown(d / "recording.json",10001,10001)
PYSEED
      # Remount after out-of-band seeding to avoid stale client directory caches.
      docker rm -f "$keeper" >/dev/null
      docker run -d --name "$keeper" --network none --entrypoint /bin/sleep --mount "type=volume,src=$volume,dst=/data,volume-nocopy" "$prefix-candidate" 3600 >/dev/null
    else
      reader candidate seed "$n"
    fi
    for version in baseline candidate; do
      reader "$version" "$version" "$n"
    done
    prev=$n
  done
done
