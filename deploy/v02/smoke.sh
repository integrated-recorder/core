#!/bin/bash
# Run only inside the disposable --network none CI container.
set -euo pipefail
umask 077
test -f /.dockerenv
test ! -e /etc/ir-turn
test ! -e /var/lib/ir-witness
test ! -e /var/lib/ir-discovery
for role in discovery witness; do
  useradd --system --no-create-home --user-group "ir-$role"
  install -d -o "ir-$role" -m 0700 "/var/lib/ir-$role" "/etc/ir-$role"
  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost \
    -addext subjectAltName=IP:127.0.0.1 -out "/etc/ir-$role/fullchain.pem" \
    -keyout "/etc/ir-$role/tls-key.pem" 2>/dev/null
  chown "ir-$role" "/etc/ir-$role/"*.pem
done
install -d -m 0700 -o ir-witness /var/lib/ir-witness/data
runuser -u ir-witness -- /usr/local/libexec/ir-identity-witness --generate-key \
  --signing-key /var/lib/ir-witness/signing-key.pem >/dev/null
for role in discovery witness; do
  executable=$(sed -n 's/^ExecStart=//p' "ir-$role.service")
  runuser -u "ir-$role" -- env $(cat "$role.env.example") "$executable" &
done
for ep in discovery:8443:ok witness:9443:ready; do
  IFS=: read -r role port body <<< "$ep"
  result=$(curl --retry 12 --retry-connrefused --retry-delay 1 --max-time 3 -fsS \
    --cacert "/etc/ir-$role/fullchain.pem" "https://127.0.0.1:$port/healthz")
  test "$result" = "$body"
  echo "$role HTTPS health passed"
done
PUBLIC_IP=127.0.0.1 TURN_NAME=turn.example.test python3 configure-turn.py
install -d -o turnserver -m 0700 /run/ir-turn
runuser -u turnserver -- /usr/bin/turnserver -c /etc/ir-turn/turnserver.conf >/dev/null 2>&1 &
pid=$!
for attempt in {1..50}; do
  kill -0 "$pid"
  if grep -q ':0D96 ' /proc/net/udp; then break; fi
  sleep 0.1
done
./turn-check
