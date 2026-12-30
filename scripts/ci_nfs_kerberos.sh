#!/usr/bin/env bash
# Build before entering the standalone provider's loopback-only KDC lab.
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${IR_RUNNER_KIND:-} == github-hosted &&
   ${RUNNER_OS:-} == Linux && ${GITHUB_REPOSITORY:-} == integrated-recorder/core &&
   $(git -C _nfs rev-parse HEAD) == f829f0c63d6238de8533a04a5a3e8849a2bfff82 ]]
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
# Match the build identity of the real control plane and recording engine
# prepared by ci-core-ui.sh. Only the catalog timing is controlled in the test.
info=github.com/integrated-recorder/core/internal/buildinfo
flags="-X $info.version=$IR_NFS_CORE_VERSION -X $info.commit=$(git rev-parse HEAD)"
flags+=" -X $info.buildTime=2026-01-01T00:00:00Z -X $info.releaseChannel=stable"
go test -c -ldflags "$flags" -o "$stage/bin/live.test" ./internal/runtimehost/bootstrap

# Test the active lease against two real, independently pinned releases.
curl -fsSL --retry 3 --proto '=https' --proto-redir '=https' \
  https://github.com/integrated-recorder/storage.nfs/releases/download/v0.2.1/integrated-recorder-storage-nfs_linux_amd64 \
  -o "$stage/bin/next"
echo "ce668508b07efc37caeca9cdaf60c575fa547eac5ff7a6e90ca56138aa278466  $stage/bin/next" | sha256sum --check
chmod 555 "$stage/bin/live.test" "$stage/bin/next"
[[ $("$stage/bin/provider" --version) == 0.2.0 && $("$stage/bin/next" --version) == 0.2.1 ]]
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
