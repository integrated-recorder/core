#!/usr/bin/env bash
# Build before entering the standalone provider's loopback-only KDC lab.
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${IR_RUNNER_KIND:-} == github-hosted &&
   ${RUNNER_OS:-} == Linux && ${GITHUB_REPOSITORY:-} == integrated-recorder/core &&
   $(git -C _nfs rev-parse HEAD) == 2ec879c4d08aa9cf0bb1a72f4f6a26a8070a13da ]]
export CGO_ENABLED=0
work=$(mktemp -d /tmp/ir-kerberos.XXXXXXXX)
stage=
cleanup() {
  if [[ $stage == /tmp/ir-core-ui.???????? ]]; then sudo rm -rf -- "$stage"; fi
  rm -rf -- "$work"
}
trap cleanup EXIT
curl -fsSL --retry 3 --proto '=https' --proto-redir '=https' \
  https://github.com/integrated-recorder/storage.nfs/releases/download/v0.2.0/integrated-recorder-storage-nfs_linux_amd64 \
  -o "$work/provider"
echo "75ee7f63771677db4173402180464b3a011f4743019efadb0e5116d8442e2420  $work/provider" | sha256sum --check
chmod 555 "$work/provider"
stage=$(bash _nfs/scripts/ci-core-ui.sh prepare "$PWD" "$work/provider")
[[ $stage == /tmp/ir-core-ui.???????? && -x $stage/bin/runtime-host ]]
install -m 755 scripts/test_nfs_kerberos.py "$stage/scripts/"
# The published provider test originally targets 0.2.7 over HTTP. Use the
# lab Host's self-signed TLS listener only in this loopback-only browser.
sed -i -e 's@check(/\^http:@check(/^https:@' \
  -e "s/newContext({ locale: 'en-US' })/newContext({ locale: 'en-US', ignoreHTTPSErrors: true })/" \
  "$stage/scripts/test-nfs-v4-ui.mjs"
grep -Fq 'check(/^https:' "$stage/scripts/test-nfs-v4-ui.mjs"
go test -c -o "$stage/bin/live.test" ./internal/runtimehost/bootstrap

# A second local executable differs only in its version. Never upload it.
source_file="$PWD/_nfs/internal/provider/provider.go"
sed 's/Version = "0.2.0"/Version = "0.2.1"/' "$source_file" > "$work/provider.go"
printf '{"Replace":{"%s":"%s"}}\n' "$source_file" "$work/provider.go" > "$work/overlay.json"
go build -C _nfs -buildvcs=false -overlay "$work/overlay.json" -trimpath \
  -o "$stage/bin/next" ./cmd/integrated-recorder-storage-nfs
chmod 555 "$stage/bin/live.test" "$stage/bin/next"
[[ $("$stage/bin/next" --version) == 0.2.1 ]]
# Install through the real catalog while online. No KDC credentials exist yet.
sudo -n setpriv --reuid=10001 --regid=10001 --clear-groups env -i PATH=/usr/bin:/bin HOME="$stage/state" \
  /usr/bin/python3 -B "$stage/scripts/test_nfs_kerberos.py" install "$stage"

# Add the same bounded HLS source address as the Docker acceptance test to
# the private namespace's loopback. Keep every lab guard and the production
# URL checks. There is no external route in this namespace.
test "$(grep -c '^ip link set lo up$' _nfs/scripts/ci-nfsv4.sh)" = 1
sed '/^ip link set lo up$/a ip address add 192.31.196.249/32 dev lo' \
  _nfs/scripts/ci-nfsv4.sh > "$work/isolated.sh"
bash "$work/isolated.sh" "$stage/scripts/test_nfs_kerberos.py" exercise "$stage"
