"""
Windows "run at login" manager (local hosting only).

Registers / unregisters the bot in the current user's startup apps via the
registry Run key (HKCU — no admin rights needed).

Behaviour (decided by STARTUP_PROMPT in the environment, default: true)
    STARTUP_PROMPT=false -> never shows anything, never touches the registry.
    STARTUP_PROMPT=true  -> when you launch the bot by hand, a small window shows the
                            current status and lets you Add / Remove / Keep as is.
                            When Windows launches the bot at login (the registered
                            command carries --autostart) the window is skipped, so
                            a normal boot never nags you or waits for a click.

The window closes by itself after STARTUP_PROMPT_TIMEOUT seconds (default 45) and
the bot continues unchanged, so an unattended machine can never get stuck on it.
Ticking "Don't ask again" writes STARTUP_PROMPT=false into .env; set it back to
true there whenever you want the window (and the Remove button) back.
"""

import os
import re
import sys
from pathlib import Path

try:
    import winreg
except ImportError:          # not Windows
    winreg = None

RUN_KEY    = r"Software\Microsoft\Windows\CurrentVersion\Run"
VALUE_NAME = "BybitKeepAlive"
AUTOSTART_ARG = "--autostart"   # carried by the registered command: Windows launched us at login
RELAUNCH_ARG  = "--relaunch"    # the auto-updater restarted us: never show the window
ENV_FILE = Path(__file__).resolve().parent / ".env"


def _log(msg: str):
    print(f"[startup] {msg}")


# ── registry helpers ─────────────────────────────────────────────────────────
def build_command(script: Path, value_name: str = VALUE_NAME) -> str:
    """Command Windows will run at login: pythonw (no console) + the launcher script."""
    exe = Path(sys.executable)
    pyw = exe.with_name("pythonw.exe")
    interpreter = pyw if pyw.exists() else exe
    return f'"{interpreter}" "{Path(script).resolve()}" {AUTOSTART_ARG}'


def get_registered(value_name: str = VALUE_NAME) -> str | None:
    """Return the registered command, or None if not registered."""
    if winreg is None:
        return None
    try:
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, RUN_KEY, 0, winreg.KEY_READ) as key:
            value, _ = winreg.QueryValueEx(key, value_name)
            return value
    except FileNotFoundError:
        return None


def register(command: str, value_name: str = VALUE_NAME):
    with winreg.CreateKeyEx(winreg.HKEY_CURRENT_USER, RUN_KEY, 0, winreg.KEY_SET_VALUE) as key:
        winreg.SetValueEx(key, value_name, 0, winreg.REG_SZ, command)


def unregister(value_name: str = VALUE_NAME) -> bool:
    try:
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, RUN_KEY, 0, winreg.KEY_SET_VALUE) as key:
            winreg.DeleteValue(key, value_name)
        return True
    except FileNotFoundError:
        return False


# ── .env flag helper ─────────────────────────────────────────────────────────
def set_env_flag(name: str, value: str, env_file: Path = ENV_FILE):
    """Set NAME=value in .env (replace the line if present, else append)."""
    lines = env_file.read_text(encoding="utf-8").splitlines() if env_file.exists() else []
    pattern = re.compile(rf"^\s*{re.escape(name)}\s*=")
    for i, line in enumerate(lines):
        if pattern.match(line):
            lines[i] = f"{name}={value}"
            break
    else:
        lines.append(f"{name}={value}")
    env_file.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _flag(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


# ── popup ────────────────────────────────────────────────────────────────────
def _popup(status_text: str, registered: bool, timeout: int) -> tuple[str, bool]:
    """
    Show the window. Returns (action, dont_ask_again)
    where action is one of: "add", "remove", "keep".
    Closing the window or the timeout both mean "keep".
    """
    import tkinter as tk

    result = {"action": "keep"}
    root = tk.Tk()
    root.title("Bybit Keep-Alive — Windows startup")
    root.resizable(False, False)
    root.attributes("-topmost", True)

    tk.Label(root, text="Run Bybit Keep-Alive automatically when Windows starts?",
             font=("Segoe UI", 11, "bold"), padx=20, pady=(14)).pack()
    tk.Label(root, text=status_text, font=("Segoe UI", 10), padx=20, justify="center").pack()

    dont_ask = tk.BooleanVar(value=False)
    tk.Checkbutton(root, text="Don't ask again (sets STARTUP_PROMPT=false in .env)",
                   variable=dont_ask, font=("Segoe UI", 9)).pack(pady=(10, 0))

    countdown = tk.Label(root, text="", font=("Segoe UI", 9), fg="#666666")
    countdown.pack(pady=(6, 0))

    def choose(action):
        result["action"] = action
        root.destroy()

    buttons = tk.Frame(root, pady=12)
    buttons.pack()
    if registered:
        tk.Button(buttons, text="Remove from startup", width=20,
                  command=lambda: choose("remove")).grid(row=0, column=0, padx=5)
        tk.Button(buttons, text="Update / re-add", width=16,
                  command=lambda: choose("add")).grid(row=0, column=1, padx=5)
    else:
        tk.Button(buttons, text="Add to startup", width=20,
                  command=lambda: choose("add")).grid(row=0, column=0, padx=5)
    tk.Button(buttons, text="Keep as is", width=16,
              command=lambda: choose("keep")).grid(row=0, column=2 if registered else 1, padx=5)

    remaining = {"s": timeout}

    def tick():
        if remaining["s"] <= 0:
            choose("keep")
            return
        countdown.config(text=f"Continuing unchanged in {remaining['s']}s…")
        remaining["s"] -= 1
        root.after(1000, tick)

    root.protocol("WM_DELETE_WINDOW", lambda: choose("keep"))
    root.update_idletasks()
    w, h = root.winfo_reqwidth(), root.winfo_reqheight()
    x = (root.winfo_screenwidth() - w) // 2
    y = (root.winfo_screenheight() - h) // 3
    root.geometry(f"+{x}+{y}")
    tick()
    root.mainloop()
    return result["action"], dont_ask.get()


# ── entry point used by run_local.py ─────────────────────────────────────────
def ensure_startup_registered(script: Path):
    """Call once, before the bot starts. Never raises — startup UI must not block the bot."""
    if winreg is None:
        return
    try:
        if not _flag("STARTUP_PROMPT", True):
            return                                   # flag off: completely silent

        command   = build_command(script)
        current   = get_registered()
        launched_by_windows = AUTOSTART_ARG in sys.argv[1:]

        if RELAUNCH_ARG in sys.argv[1:]:
            return                                   # restarted by the auto-updater: nobody is there to click
        if current is not None and launched_by_windows:
            return                                   # normal boot of a registered bot: no window

        if current is None:
            status = "Status: NOT in Windows startup."
        elif current == command:
            status = "Status: already in Windows startup."
        else:
            status = "Status: in Windows startup, but pointing to a different path/interpreter.\nChoose 'Update / re-add' to fix it."

        timeout = int(os.getenv("STARTUP_PROMPT_TIMEOUT", "45") or 45)
        action, dont_ask = _popup(status, current is not None, timeout)

        if action == "add":
            register(command)
            _log("Added to Windows startup.")
        elif action == "remove":
            _log("Removed from Windows startup." if unregister() else "Was not in Windows startup.")
        else:
            _log("Startup registration left unchanged.")

        if dont_ask:
            set_env_flag("STARTUP_PROMPT", "false")
            _log("STARTUP_PROMPT=false written to .env (set it to true to bring the window back).")
    except Exception as e:
        _log(f"Startup manager skipped due to error: {e}")
