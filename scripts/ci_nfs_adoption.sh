#!/usr/bin/env bash
# A private loopback export on a disposable GitHub-hosted VM only.
set -euo pipefail
if [[ ${GITHUB_ACTIONS:-} != true || ${IR_RUNNER_KIND:-} != github-hosted ||
      ${RUNNER_OS:-} != Linux || ${GITHUB_REPOSITORY:-} != integrated-recorder/core ||
      ( ${GITHUB_REF:-} != refs/heads/feat/v0.2-nfs-adoption && ${GITHUB_REF:-} != refs/heads/feat/v0.2-m0-foundation &&
        ${GITHUB_REF:-} != refs/heads/feat/seamless-recording-updates &&
        ${GITHUB_REF:-} != refs/heads/main &&
        ${GITHUB_REF:-} != refs/tags/v0.2.8 &&
        ${GITHUB_REF:-} != refs/heads/feat/kerberos-storage ) || $(uname -s) != Linux ]]; then
  echo 'Requires the disposable NFS adoption workflow' >&2
  exit 1
fi
if [[ -e /etc/nfs.conf.d/ir-adoption.conf ]] || grep -qs '^[^#[:space:]]' /etc/exports /etc/exports.d/*.exports; then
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
sudo tee /etc/nfs.conf.d/ir-adoption.conf >/dev/null <<'CONFIG'
[nfsd]
host=127.0.0.1
vers3=y
vers4=n
udp=n
CONFIG
sudo apt-get install -y --no-install-recommends nfs-kernel-server nfs-common ffmpeg python3-cryptography
root=$(mktemp -d /tmp/ir-nfs-adoption.XXXXXXXX)
exported="$root/export"
client="$root/client"
cleanup() {
  if mountpoint -q "$client"; then sudo umount "$client" || return 1; fi
  sudo exportfs -u "127.0.0.1:$exported" >/dev/null 2>&1 || true
  sudo systemctl stop nfs-server || true
  sudo rm -f /etc/nfs.conf.d/ir-adoption.conf
  if ! mountpoint -q "$client"; then sudo rm -rf -- "$root"; fi
}
trap cleanup EXIT
sudo chmod 0755 "$root"
sudo install -d -m 0755 "$exported" "$client"
sudo install -d -m 0755 -o 10001 -g 10001 "$exported/archive" "$exported/unrelated" "$exported/web"
sudo systemctl start nfs-server
# The unprivileged provider uses a TCP source port above 1024. This export
# remains restricted to the loopback-only server and client.
sudo exportfs -i -o rw,sync,insecure,root_squash,no_subtree_check,fsid=1 "127.0.0.1:$exported"
sudo mount -t nfs -o vers=3,proto=tcp,mountproto=tcp,hard,nosuid,nodev,noexec \
  "127.0.0.1:$exported" "$client"
findmnt -n -o FSTYPE,SOURCE,OPTIONS --mountpoint "$client" | grep -E 'nfs .*vers=3'
CGO_ENABLED=0 go test -c -o "$root/archive-fixture.test" ./internal/storageprocess
# The candidate is built from the exact checked-out commit. The baseline is
# installed from v0.2.7 on branches and for the v0.2.8 tag.
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
if [[ ${GITHUB_EVENT_NAME:-} != workflow_dispatch || $GITHUB_REF != refs/tags/v0.2.8 ]]; then
  docker build --quiet --build-arg "VERSION=0.2.8" \
    --build-arg "COMMIT=${GITHUB_SHA}" --build-arg "BUILD_TIME=$(git show -s --format=%cI HEAD)" \
    --build-arg RELEASE_CHANNEL=stable \
    --tag "ir-nfs-adoption:${GITHUB_SHA}" . >/dev/null
fi
env -u IR_INSTALL_GITHUB_API_TOKEN npm --prefix web run build
IR_DOCKER_ARCHIVE_FIXTURE_BINARY="$root/archive-fixture.test" \
  IR_NFS_ADOPTION_ROOT="$root" IR_NFS_ADOPTION_EXPORT="$exported" \
  IR_NFS_ADOPTION_CLIENT="$client" python3 scripts/test_nfs_adoption.py -v | tee "$root/adoption.log"
grep -Fxq 'Official NFSv3 adoption, restart, reverse adoption and VOD PASS' "$root/adoption.log"
grep -Fq 'Live NFSv3 PASS provider=local mode=web ' "$root/adoption.log"
grep -Fq 'Live NFSv3 PASS provider=local mode=automatic ' "$root/adoption.log"
grep -Fq 'Live NFSv3 PASS provider=nfs mode=automatic ' "$root/adoption.log"
grep -Fxq "NFSv3 live updates, cold restart and authenticated readback PASS $GITHUB_SHA" "$root/adoption.log"
if [[ ${GITHUB_EVENT_NAME:-} == workflow_dispatch && $GITHUB_REF == refs/tags/v0.2.8 ]]; then
  grep -Fq "Official v0.2.7 to published v0.2.8 installer PASS $GITHUB_SHA sha256:" "$root/adoption.log"
fi
