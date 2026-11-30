import os
import subprocess
import tempfile
import unittest
from pathlib import Path

WATCHDOG = Path(__file__).resolve().parents[1] / "deploy/coordinator-link-watchdog.sh"


class CoordinatorLinkWatchdogTests(unittest.TestCase):
    def test_isolated_miss_reconnect_cooldown_and_recovery(self):
        with tempfile.TemporaryDirectory() as tmp:
            fixture = Path(tmp)
            commands = {
                "sleep": "[ -s probes ]",
                "timeout": 'shift; exec "$@"',
                "tailscale": """
if [ "$1" = ping ]; then
    [ "$*" = 'ping --tsmp --c=1 --timeout=4s 192.0.2.5' ] || exit 2
    read -r result < probes
    sed '1d' probes > remaining && mv remaining probes
    echo probe >> calls
    exit "$result"
fi
[ "$*" = 'debug break-derp-conns' ] || exit 2
echo reconnect >> calls
""",
            }
            for name, script in commands.items():
                command = fixture / name
                command.write_text(f"#!/bin/sh\n{script}\n")
                command.chmod(0o755)
            probes = [0, 1, 0] + [1] * 9 + [0] + [1] * 3 + [0]
            (fixture / "probes").write_text("".join(f"{result}\n" for result in probes))

            result = subprocess.run(
                ["sh", WATCHDOG],
                cwd=fixture,
                env=os.environ
                | {
                    "PATH": f"{fixture}:{os.environ['PATH']}",
                    "ROUTER_TAILNET_ADDRESS": "192.0.2.5",
                },
                capture_output=True,
                text=True,
                timeout=5,
            )

            self.assertEqual((fixture / "probes").read_text(), "")
            self.assertEqual(
                (fixture / "calls").read_text().splitlines(),
                ["probe"] * 6
                + ["reconnect"]
                + ["probe"] * 6
                + ["reconnect"]
                + ["probe"] * 4
                + ["reconnect", "probe"],
            )
            self.assertEqual(result.stdout.count("router reachable again"), 2)
            self.assertEqual(result.stderr.count("router unreachable"), 3)
