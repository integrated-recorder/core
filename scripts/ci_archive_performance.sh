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
truncate -s 512M "$root/nfs.ext4"
mkfs.ext4 -q -b 4096 -m 0 -N 131072 "$root/nfs.ext4"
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
  PYTHONPATH=scripts python3 - "$port" <<'PYSETUP'
import sys
from test_storage_provider_linux_acceptance import bootstrap_and_capture_session, installed_api
port = int(sys.argv[1])
owner = bootstrap_and_capture_session(port)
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
  docker rm -f "$container" >/dev/null
  docker rm -f "$keeper" >/dev/null
done
