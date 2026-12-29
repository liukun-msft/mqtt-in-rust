#!/usr/bin/env bash
# Background MQTT 5.0 traffic generator used by docs/demo.tape
set -u

# Wait until the broker TCP port is accepting connections
for _ in $(seq 1 50); do
  if (echo >/dev/tcp/127.0.0.1/1883) 2>/dev/null; then
    break
  fi
  sleep 0.2
done

# Start two persistent MQTT 5.0 subscribers (direct + shared subscription)
mqtt-in-rust sub --protocol 5 --client-id dashboard-sub -t 'sensors/#' -q 1 >/dev/null 2>&1 &
S1=$!
mqtt-in-rust sub --protocol 5 --client-id alert-worker -t '$share/ops/alerts/+' -q 1 >/dev/null 2>&1 &
S2=$!

cleanup() {
  kill "$S1" "$S2" 2>/dev/null || true
}
trap cleanup EXIT

sleep 0.4

mqtt-in-rust pub --protocol 5 --client-id edge-gw-1 \
  -t 'sensors/room1/temp' \
  -m '{"temp":23.5,"humidity":48,"ok":true}' \
  -q 1 --retain \
  --content-type application/json \
  --message-expiry 300 \
  --user-prop unit=celsius >/dev/null 2>&1

sleep 0.6

mqtt-in-rust pub --protocol 5 --client-id edge-gw-2 \
  -t 'sensors/room2/temp' \
  -m '{"temp":21.8,"humidity":52,"ok":true}' \
  -q 2 \
  --content-type application/json \
  --user-prop unit=celsius >/dev/null 2>&1

sleep 0.6

mqtt-in-rust pub --protocol 5 --client-id gateway-mon \
  -t 'alerts/gateway' \
  -m 'reconnected in 42ms (tls1.3)' \
  -q 1 >/dev/null 2>&1

sleep 0.6

mqtt-in-rust pub --protocol 5 --client-id edge-gw-1 \
  -t 'sensors/room1/power' \
  -m '{"watts":184.2,"voltage":220.4}' \
  -q 1 \
  --content-type application/json >/dev/null 2>&1

sleep 0.6

mqtt-in-rust pub --protocol 5 --client-id edge-gw-2 \
  -t 'sensors/room2/temp' \
  -m '{"temp":22.1,"humidity":51,"ok":true}' \
  -q 2 --retain \
  --content-type application/json \
  --user-prop unit=celsius >/dev/null 2>&1

# Keep subscribers visible in the [2] Clients tab for the rest of the recording
sleep 14
