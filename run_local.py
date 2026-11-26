"""
Run the Bybit Keep-Alive bot on your Windows machine.

Order of things:
  1. work from this folder (so .env and bybit_bot_state.json resolve even when
     Windows launches the bot at login with a different working directory)
  2. if running without a console (pythonw at login), send output to local_run.log
  3. Windows-startup manager (popup / registry) — controlled by STARTUP_PROMPT in .env
  4. start the bot, with auto-update from GitHub (AUTO_UPDATE in .env, default on)

If a freshly deployed version crashes on start, auto_update restores the previous one.
"""

import asyncio
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
os.chdir(HERE)

try:                                    # FIRST thing: every print / log / traceback also goes to local_run.log
    import logsetup
    logsetup.install(HERE / "local_run.log")
except Exception:                       # never let the log setup stop the bot: fall back to the old behaviour
    if sys.stdout is None or sys.stderr is None:      # pythonw: no console
        _log_file = open(HERE / "local_run.log", "a", buffering=1, encoding="utf-8")
        sys.stdout = sys.stderr = _log_file

from dotenv import load_dotenv

load_dotenv(HERE / ".env")


import auto_update
from startup_manager import ensure_startup_registered


def _run():
    import bot

    local = bot.HostProfile(
        name="local",
        label="local Windows machine",
        restart_marker=None,      # no systemd scheduled restarts locally
        startup_call=False,       # no phone call every time the PC boots; crash alerts still call
        auto_update=True,         # follow GitHub and redeploy itself (the VPS has GitHub Actions instead)
    )
    asyncio.run(bot.main(local))


if __name__ == "__main__":
    ensure_startup_registered(Path(__file__))
    try:
        _run()
    except Exception as exc:
        auto_update.boot_failure_guard(exc)   # rolls back + relaunches if this was the first start after an update
        raise
