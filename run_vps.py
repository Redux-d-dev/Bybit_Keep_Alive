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

try:                                    # FIRST thing: every print / log / traceback also goes to vps_run.log
    import logsetup
    logsetup.install(Path(__file__).resolve().parent / "vps_run.log", mirror="stream")   # journald keeps its copy
except Exception:                       # never let the log setup stop the bot
    pass

import bot

VPS = bot.HostProfile(
    name="vps",
    label="VPS",
    restart_marker=Path("/tmp/bybit_scheduled_restart"),
    startup_call=True,
)

if __name__ == "__main__":
    asyncio.run(bot.main(VPS))
