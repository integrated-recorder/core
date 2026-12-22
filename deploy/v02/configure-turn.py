"""Provision one new private coturn configuration on a dedicated Linux host."""

import grp
import ipaddress
import os
import secrets
from pathlib import Path

ip = str(ipaddress.IPv4Address(os.environ["PUBLIC_IP"]))
name = os.environ["TURN_NAME"]
if not all(c.isalnum() or c in ".-" for c in name) or not name:
    raise SystemExit("invalid hostname")
group = grp.getgrnam("turnserver").gr_gid
base = Path("/etc/ir-turn")
base.mkdir(mode=0o750)
os.chown(base, 0, group)
os.chmod(base, 0o750)
secret = secrets.token_hex(32)


def write(path, content, mode, gid):
    fd = os.open(base / path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
    with os.fdopen(fd, "w") as f:
        f.write(content)
        os.fchown(f.fileno(), 0, gid)
        os.fchmod(f.fileno(), mode)


write("shared-secret", secret, 0o600, 0)
write("turnserver.conf", f"""listening-ip={ip}
relay-ip={ip}
listening-port=3478
min-port=49160
max-port=49259
realm={name}
use-auth-secret
static-auth-secret={secret}
fingerprint
no-tls
no-dtls
no-cli
no-multicast-peers
no-tcp
denied-peer-ip=10.0.0.0-10.255.255.255
denied-peer-ip=172.16.0.0-172.31.255.255
denied-peer-ip=192.168.0.0-192.168.255.255
denied-peer-ip=169.254.0.0-169.254.255.255
denied-peer-ip=100.64.0.0-100.127.255.255
no-tcp-relay
user-quota=4
total-quota=100
pidfile=/run/ir-turn/turnserver.pid
log-file=/dev/null
""", 0o640, group)
