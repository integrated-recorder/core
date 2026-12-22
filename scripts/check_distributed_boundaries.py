"""Assert the local canonical writer stays independent of peer services."""
import subprocess
import sys


def main():
    local = ("acquire", "archiveindex", "storage", "runtimehost/recordingowner")
    forbidden = ("authority", "discovery", "globalidentity", "identitywitness",
                 "lease", "nodeidentity", "peerapi", "peertransport", "replication",
                 "replicacoordinator", "witnessservice")
    module = subprocess.check_output(["go", "list", "-m"], text=True).strip()
    deps = subprocess.check_output(
        ["go", "list", "-deps", *("./internal/" + pkg for pkg in local)], text=True
    ).splitlines()
    prefixes = [f"{module}/internal/{pkg}/" for pkg in forbidden] + ["github.com/pion/"]
    rejected = sorted(dep for dep in deps if (dep + "/").startswith(tuple(prefixes)))
    if rejected:
        sys.exit("Distributed dependencies in local writer: " + ", ".join(rejected))
    print("Local writer dependency check passed:", ", ".join(local))


if __name__ == "__main__":
    main()
