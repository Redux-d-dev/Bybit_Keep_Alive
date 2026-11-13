"""
Run the Bybit Keep-Alive bot on the VPS (Linux / systemd).

Everything that only makes sense on the VPS lives here:
  * the scheduled-restart marker file written by the systemd restart service
  * the startup phone call + "starting up on VPS" wording

systemd ExecStart should point at this file:
    /home/ademo/bybit-keepalive/venv/bin/python3 /home/ademo/bybit-keepalive/run_vps.py
(Live-login helper from your PC: connect_login.py)
"""

import asyncio
from pathlib import Path

import bot

VPS = bot.HostProfile(
    name="vps",
    label="VPS",
    restart_marker=Path("/tmp/bybit_scheduled_restart"),
    startup_call=True,
)

if __name__ == "__main__":
    asyncio.run(bot.main(VPS))
