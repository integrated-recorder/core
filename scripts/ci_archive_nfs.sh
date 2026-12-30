#!/usr/bin/env bash
# Disposable GitHub-hosted VM only. No inputs for external servers or exports.
set -euo pipefail
if [[ ${GITHUB_ACTIONS:-} != true || ${IR_RUNNER_KIND:-} != github-hosted ||
      ${RUNNER_OS:-} != Linux || ${GITHUB_REPOSITORY:-} != integrated-recorder/core ||
      $(uname -s) != Linux || ( ${GITHUB_REF:-} != refs/heads/feat/v0.2-m0-foundation &&
      ${GITHUB_REF:-} != refs/tags/v0.2.7 && ${GITHUB_REF:-} != refs/tags/v0.2.8 &&
      ${GITHUB_REF:-} != refs/heads/feat/kerberos-storage ) ]]; then
  echo 'Requires the disposable Linux acceptance workflow' >&2
  exit 1
fi
if [[ -e /etc/nfs.conf.d/ir-local.conf ]] || grep -qs '^[^#[:space:]]' /etc/exports /etc/exports.d/*.exports; then
  echo 'Refusing to modify existing export configuration' >&2
  exit 1
fi
if systemctl is-active --quiet nfs-server; then
  echo 'Refusing to reconfigure an existing NFS server' >&2
  exit 1
fi
sudo apt-get update -qq
if ! modinfo nfsd >/dev/null 2>&1; then
  sudo apt-get install -y --no-install-recommends "linux-modules-extra-$(uname -r)"
fi
sudo modprobe nfsd
sudo modprobe nfs
sudo install -d /etc/nfs.conf.d
sudo tee /etc/nfs.conf.d/ir-local.conf >/dev/null <<'CONFIG'
[nfsd]
host=127.0.0.1
vers3=y
vers4=y
udp=n
grace-time=10
lease-time=10
CONFIG
sudo apt-get install -y --no-install-recommends nfs-kernel-server nfs-common python3-cryptography ffmpeg

root=$(mktemp -d /tmp/ir-archive-nfs.XXXXXXXX)
exported="$root/export"
client="$root/client"
client3="$root/client3"
volume="$(basename "$root")-v3"
cleanup() {
  docker volume rm "$volume" >/dev/null 2>&1 || true
  if mountpoint -q "$client3"; then sudo umount "$client3"; fi
  if mountpoint -q "$client"; then sudo umount "$client"; fi
  sudo exportfs -u "127.0.0.1:$exported"
  sudo systemctl stop nfs-server
  sudo umount "$exported"
}
sudo install -d -m 0755 "$exported" "$client" "$client3"
# Keep ENOSPC confined to the temporary export, even on test failure.
truncate -s 32M "$root/nfs.ext4"
mkfs.ext4 -q -b 4096 -m 0 "$root/nfs.ext4"
sudo mount -o loop,nodev,nosuid,noexec "$root/nfs.ext4" "$exported"
sudo install -d -m 0755 -o 10001 -g 10001 "$exported/archive" "$exported/restore"
sudo install -d -m 0555 -o 10001 -g 10001 "$exported/denied"
sudo systemctl start nfs-server
sudo exportfs -i -o rw,sync,root_squash,no_subtree_check,fsid=0 "127.0.0.1:$exported"
trap cleanup EXIT
sudo mount -t nfs4 -o vers=4.2,proto=tcp,hard,nosuid,nodev,noexec 127.0.0.1:/ "$client"
findmnt -n -o FSTYPE,SOURCE,OPTIONS --mountpoint "$client"
[[ $(stat -c '%u:%g:%a' "$client/archive") == 10001:10001:755 ]]
if [[ -n ${IR_SIGNED_ASSETS:-} ]]; then
  docker volume create --driver local --opt type=nfs \
    --opt "o=addr=127.0.0.1,vers=3,proto=tcp,mountproto=tcp,hard,nosuid,nodev,noexec" \
    --opt "device=:$exported/archive" "$volume" >/dev/null
  /usr/bin/python3 scripts/ci_signed_nfs.py "$volume"
  exit 0
fi
# A client root write must be squashed, even on loopback.
sudo python3 - "$client/archive/forbidden" <<'PYTHON'
import pathlib
import sys

try:
    pathlib.Path(sys.argv[1]).touch(exist_ok=False)
except PermissionError:
    print("NFS root write denied")
else:
    raise SystemExit("NFS root write unexpectedly succeeded")
PYTHON
IR_RUN_ARCHIVE_MOUNT=1 IR_NFS_SCRATCH="$client/archive" IR_NFS_DENIED="$client/denied" \
  python3 scripts/test_storage_provider_linux_acceptance.py ArchiveMountAcceptance -v
[[ $(stat -c '%u:%g:%a' "$exported/archive") == 10001:10001:755 ]]
[[ $(stat -c '%u:%g:%a' "$exported/denied") == 10001:10001:555 ]]

# Mount the same isolated export over NFSv3 for an independent df reading.
# Docker mounts it separately through its local named-volume driver.
sudo mount -t nfs -o vers=3,proto=tcp,mountproto=tcp,hard,nosuid,nodev,noexec \
  "127.0.0.1:$exported/archive" "$client3"
findmnt -n -o FSTYPE,SOURCE,OPTIONS --mountpoint "$client3"
df_bytes=$(df -B1 --output=size,used,avail "$client3" | awk 'NR == 2 {print $1, $2, $3}')
[[ -n $df_bytes ]]
docker volume create --driver local --opt type=nfs \
  --opt "o=addr=127.0.0.1,vers=3,proto=tcp,mountproto=tcp,hard,nosuid,nodev,noexec" \
  --opt "device=:$exported/archive" "$volume" >/dev/null
mount_fixture="$root/mount-fixture"
mkdir "$mount_fixture"
CGO_ENABLED=0 go test -c -o "$mount_fixture/fixture" ./internal/storageprocess
CGO_ENABLED=0 go build -trimpath -o "$mount_fixture/storage.local" ./cmd/storage-local
printf '%s\n' 'FROM scratch' 'COPY fixture storage.local /' > "$mount_fixture/Dockerfile"
mount_image=$(docker build --quiet "$mount_fixture")
docker run --rm --network none --read-only --user 10001:10001 --cap-drop ALL \
  --security-opt no-new-privileges --tmpfs /tmp:rw,nosuid,nodev,exec,size=192m,mode=1777 \
  --mount "type=volume,src=$volume,dst=/data/recordings,volume-nocopy" \
  -e IR_ARCHIVE_MOUNT_TEST=nfs3 -e "IR_ARCHIVE_DF_BYTES=$df_bytes" \
  "$mount_image" /fixture -test.v -test.run '^TestStorageLocalSeparateArchiveRestart$' -test.timeout 3m \
  | tee "$root/nfs3.log"
grep -q '^--- PASS: TestStorageLocalSeparateArchiveRestart ' "$root/nfs3.log"
[[ -z $(sudo ls -A "$exported/archive") ]]

# Exercise the real installer on this same NFSv3 named volume.
CGO_ENABLED=0 go test -c -o "$mount_fixture/replication.test" ./internal/replication
IR_NFS_UPGRADE_VOLUME="$volume" IR_NFS_UPGRADE_DF="$df_bytes" \
  IR_DOCKER_ARCHIVE_FIXTURE_BINARY="$mount_fixture/fixture" \
  IR_DOCKER_RECOVERY_FIXTURE_BINARY="$mount_fixture/replication.test" \
  python3 scripts/test_nfs_upgrade.py -v

fixture="$root/restore-fixture"
mkdir "$fixture"
CGO_ENABLED=0 go test -c -o "$fixture/replication.test" ./internal/replication
printf '%s\n' 'FROM scratch' 'COPY replication.test /replication.test' > "$fixture/Dockerfile"
image=$(docker build --quiet "$fixture")
docker run --rm --network none --read-only --user 10001:10001 --cap-drop ALL \
  --security-opt no-new-privileges --tmpfs /tmp:rw,nosuid,nodev,noexec,size=16m,mode=1777 \
  --mount "type=bind,src=$client/restore,dst=/quota" -e IR_TEST_PRIVATE_NFS=1 \
  "$image" /replication.test -test.v -test.run '^TestRestoreRetryOnFullNFS$' -test.timeout 2m | tee "$root/restore.log"
grep -q '^--- PASS: TestRestoreRetryOnFullNFS ' "$root/restore.log"
grep -q -- '--- PASS: TestRestoreRetryOnFullNFS/healthy ' "$root/restore.log"
grep -q -- '--- PASS: TestRestoreRetryOnFullNFS/exhausted ' "$root/restore.log"
grep -q -- '--- PASS: TestRestoreRetryOnFullNFS/ambiguous_link ' "$root/restore.log"
remaining=$(sudo ls -A "$exported/restore")
[[ -z $remaining ]]
