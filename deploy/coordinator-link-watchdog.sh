#!/bin/sh
set -eu

router=${ROUTER_TAILNET_ADDRESS:?Set the router tailnet IPv4 address}

# Leave initial auth and process supervision to containerboot.
sleep 60
misses=0
next_reconnect=3
while :; do
    # TSMP sends an outbound WireGuard packet and works through DERP, even
    # when an OS firewall drops ICMP. An outbound probe also wakes an idle path.
    if timeout 6s tailscale ping --tsmp --c=1 --timeout=4s "$router" >/dev/null 2>&1; then
        if [ "$misses" -ge 3 ]; then
            echo "coordinator link watchdog: router reachable again"
        fi
        misses=0
        next_reconnect=3
    else
        misses=$((misses + 1))
        if [ "$misses" -eq "$next_reconnect" ]; then
            echo "coordinator link watchdog: router unreachable, reconnecting DERP" >&2
            if ! timeout 6s tailscale debug break-derp-conns >/dev/null 2>&1; then
                echo "coordinator link watchdog: DERP reconnect command failed" >&2
            fi
            # Keep probing while limiting resets during sustained downtime.
            next_reconnect=$((misses + 6))
        fi
    fi
    sleep 20
done
