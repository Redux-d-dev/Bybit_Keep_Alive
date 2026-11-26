"""
Auto-deploy for the LOCAL host (run_local.py). The VPS never loads this: it keeps its own
GitHub Actions deploy (.github/workflows/deploy.yml).

Every 30 seconds (cheap `git ls-remote`, objects are only fetched when something changed):
  1. is there a new commit on the upstream branch?
  2. new Python files are syntax-checked straight from git (a broken commit is never applied)
  3. the code folder is made EXACTLY equal to the remote commit (`reset --hard` + `clean -fd`);
     .env, bybit_bot_state.json, local_run.log and venv/.venv are never wiped
  4. pip install -r requirements.txt, only if requirements.txt changed
  5. the bot shuts down cleanly (Telegram polling, browser, DB) and relaunches itself
  6. the new process must stay healthy for 90 s, otherwise the previous commit is restored
     automatically and the bad commit is skipped until a newer one arrives
Every step is reported on Telegram.

Safety rails
  * Local uncommitted work is never destroyed by surprise: if the folder has changes outside the
    protected files, the update is skipped (one Telegram notice) — set AUTO_UPDATE_FORCE=true to wipe
    them anyway (use that on the machine that only hosts the bot, never on your dev folder).
  * A copy that is ahead of the remote (unpushed commits), or has diverged from it, is never touched.
  * Bookkeeping lives inside .git/ so a wipe can never delete it.

Environment (.env, re-read on every check)
  AUTO_UPDATE        default true   -> set false to turn the whole thing off
  AUTO_UPDATE_FORCE  default false  -> true wipes local changes instead of skipping the update
"""

from __future__ import annotations

import ast
import asyncio
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Awaitable, Callable

ROOT = Path(__file__).resolve().parent

INTERVAL_S = 30
HEALTH_S = 90
GIT_TIMEOUT_S = 90
PIP_TIMEOUT_S = 900

KEEP = (".env", "bybit_bot_state.json", "local_run.log", "venv", ".venv")   # never wiped
NO_RESTART_PREFIXES = (".github/", "Tests/", "tests/", "docs/")             # changes here need no restart
NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)


def _log(msg: str):
    try:
        print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [update] {msg}", flush=True)
    except (OSError, ValueError):
        pass          # a broken or closed stdout must never take the updater down


# ── .env flags (re-read each time, no restart needed) ────────────────────────
def _env(name: str, default: str = "") -> str:
    try:
        from dotenv import dotenv_values
        value = dotenv_values(ROOT / ".env").get(name)
        if value is not None:
            return value
    except Exception:
        pass
    return os.environ.get(name, default)


def _flag(name: str, default: bool) -> bool:
    raw = _env(name, "").strip().lower()
    if not raw:
        return default
    return raw in ("1", "true", "yes", "on")


# ── Telegram (plain HTTPS, independent of the bot objects) ───────────────────
def notify(text: str):
    try:
        token, chat = _env("TELEGRAM_BOT_TOKEN"), _env("TELEGRAM_CHAT_ID")
        if not token or not chat:
            return
        data = urllib.parse.urlencode({"chat_id": chat, "text": text}).encode()
        urllib.request.urlopen(
            urllib.request.Request(f"https://api.telegram.org/bot{token}/sendMessage", data=data), timeout=10
        ).close()
    except Exception:
        pass


# ── git ───────────────────────────────────────────────────────────────────────
def git(*args: str, timeout: float = GIT_TIMEOUT_S) -> tuple[int, str]:
    env = os.environ.copy()
    env.update({"GIT_TERMINAL_PROMPT": "0", "GCM_INTERACTIVE": "never"})   # never wait for a password
    env.setdefault("GIT_SSH_COMMAND", "ssh -o BatchMode=yes")
    try:
        done = subprocess.run(
            ["git", *args], cwd=str(ROOT), env=env, capture_output=True, text=True, encoding="utf-8",
            errors="replace", timeout=timeout, stdin=subprocess.DEVNULL, creationflags=NO_WINDOW,
        )
    except (OSError, subprocess.TimeoutExpired) as e:
        return 1, f"{type(e).__name__}: {e}"
    out = done.stdout + (done.stderr if done.returncode != 0 else "")
    return done.returncode, out.rstrip()


_git_dir_cache: Path | None = None


def _git_dir() -> Path:
    """Bookkeeping files live inside .git/, which reset/clean never touch."""
    global _git_dir_cache
    if _git_dir_cache is None:
        code, out = git("rev-parse", "--absolute-git-dir")
        _git_dir_cache = Path(out.strip()) if code == 0 and out.strip() else ROOT / ".git"
    return _git_dir_cache


def _read_state() -> dict | None:
    try:
        return json.loads((_git_dir() / "autodeploy_state.json").read_text("utf-8"))
    except (OSError, ValueError):
        return None


def _write_state(state: dict):
    try:
        (_git_dir() / "autodeploy_state.json").write_text(json.dumps(state), "utf-8")
    except OSError as e:
        _log(f"could not write state file: {e}")


def _clear_state():
    try:
        (_git_dir() / "autodeploy_state.json").unlink(missing_ok=True)
    except OSError:
        pass


def _read_bad() -> str | None:
    try:
        return (_git_dir() / "autodeploy_bad").read_text("utf-8").strip() or None
    except OSError:
        return None


def _mark_bad(sha: str):
    try:
        (_git_dir() / "autodeploy_bad").write_text(sha, "utf-8")
    except OSError:
        pass


def _dirty() -> list[str]:
    """Changed/untracked paths that are NOT protected files or bytecode."""
    code, out = git("status", "--porcelain", "--untracked-files=all")
    if code != 0:
        return []
    names = []
    for line in out.splitlines():
        path = line[3:].strip().strip('"')
        if " -> " in path:
            path = path.split(" -> ")[-1]
        norm = path.replace("\\", "/")
        if norm.split("/")[0] in KEEP or "__pycache__" in norm or norm.endswith(".pyc"):
            continue
        names.append(norm)
    return names


def _wipe_to(rev: str) -> tuple[bool, str]:
    """Make the code folder exactly equal to `rev`; only the protected files survive."""
    code, out = git("reset", "--hard", rev)
    if code != 0:
        return False, out
    args = ["clean", "-fd"]
    for keep in KEEP:
        args += ["-e", keep]
    code, out = git(*args)
    return code == 0, out


def _syntax_error(rev: str, files: list[str]) -> str | None:
    """Name of a changed .py file that does not parse in the new version (read from git, not from disk)."""
    for name in files:
        if not name.endswith(".py"):
            continue
        code, text = git("show", f"{rev}:{name}")
        if code != 0:
            continue                      # deleted in the new version
        try:
            ast.parse(text.lstrip("\ufeff"), name)
        except (SyntaxError, ValueError):
            return name
    return None


def _python() -> str:
    exe = Path(sys.executable)
    if exe.name.lower() == "pythonw.exe" and exe.with_name("python.exe").exists():
        return str(exe.with_name("python.exe"))
    return str(exe)


def _pip() -> bool:
    try:
        done = subprocess.run(
            [_python(), "-m", "pip", "install", "-r", "requirements.txt", "--disable-pip-version-check", "-q"],
            cwd=str(ROOT), capture_output=True, text=True, encoding="utf-8", errors="replace",
            timeout=PIP_TIMEOUT_S, stdin=subprocess.DEVNULL, creationflags=NO_WINDOW,
        )
    except (OSError, subprocess.TimeoutExpired) as e:
        _log(f"pip failed: {e!r}")
        return False
    if done.returncode != 0:
        _log("pip failed: " + " | ".join((done.stdout + done.stderr).strip().splitlines()[-3:])[:300])
        return False
    return True


def _relaunch():
    """Start a fresh run_local.py (detached) — the caller exits right after."""
    exe = Path(sys.executable)
    std: dict = {}
    interactive = bool(getattr(sys.stdout, "isatty", lambda: False)())
    if interactive:      # was started from a terminal: give the new run its own console window
        py = exe.with_name("python.exe") if exe.name.lower() == "pythonw.exe" else exe
        flags = getattr(subprocess, "CREATE_NEW_CONSOLE", 0)
    else:                # background run (Windows startup): no window, output goes to local_run.log
        pyw = exe.with_name("pythonw.exe")
        py = pyw if pyw.exists() else exe
        flags = getattr(subprocess, "DETACHED_PROCESS", 0) | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        # The new process must get a VALID stdout/stderr, or every flushed print fails with [Errno 22].
        # With logsetup active the child re-installs its own file logging, so NUL is enough and, unlike an inherited
        # handle on local_run.log, it does not block log rotation on Windows. Fallback: the log file itself.
        try:
            import logsetup
            logsetup_on = logsetup._installed is not None
        except Exception:
            logsetup_on = False
        if logsetup_on:
            std = {"stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL}
        else:
            try:
                log_handle = open(ROOT / "local_run.log", "a", buffering=1, encoding="utf-8")
                std = {"stdout": log_handle, "stderr": subprocess.STDOUT}
            except OSError:
                std = {}
    subprocess.Popen(
        [str(py), str(ROOT / "run_local.py"), "--relaunch"], cwd=str(ROOT), creationflags=flags,
        close_fds=True, stdin=subprocess.DEVNULL, **std,
    )


def _exit_now():
    try:
        sys.stdout.flush()
    except Exception:
        pass
    os._exit(0)


def _rollback_files(state: dict, why: str) -> bool:
    """Put the previous commit back on disk (and its packages). Marks the bad commit. Sync, no restart."""
    old, new, subject = state["previous"], state["target"], state.get("subject", new_short(state["target"]))
    _mark_bad(new)
    notify(f"⚠️ Update {subject} failed ({why}). Going back to the previous version; "
           f"that commit is skipped until a newer one arrives.")
    ok, out = _wipe_to(old)
    if not ok:
        notify(f"🚨 Rollback failed: {out[:200]}. This machine needs a manual fix.")
        _log(f"rollback failed: {out[:200]}")
        _clear_state()
        return False
    if "requirements.txt" in state.get("files", []):
        _pip()
    _clear_state()
    return True


def new_short(sha: str) -> str:
    return sha[:7]


def boot_failure_guard(exc: BaseException):
    """run_local.py calls this when the bot crashed on start. If that start was the first one after an
    update, the previous version is restored and relaunched; otherwise this returns and the caller re-raises."""
    state = _read_state()
    if state and state.get("status") == "pending":
        if _rollback_files(state, f"the new version crashed on start: {type(exc).__name__}: {exc}"[:200]):
            _relaunch()
            _exit_now()


# ── the updater ───────────────────────────────────────────────────────────────
class AutoUpdater:
    def __init__(self, shutdown_hook: Callable[[], Awaitable[None]], failed: Callable[[], bool] = lambda: False):
        self._shutdown = shutdown_hook          # graceful stop of polling / browser / DB, provided by bot.py
        self._failed = failed                   # True when a bot task gave up for good
        self._warned: set[str] = set()

    def _say(self, key: str, message: str, telegram: bool = True):
        if key in self._warned:
            return
        self._warned.add(key)
        _log(message)
        if telegram:
            notify(f"⚠️ {message}")

    # --- one check (sync, runs in a worker thread) ----------------------------
    def _check(self) -> dict | None:
        if shutil.which("git") is None:
            self._say("git", "Auto-update cannot run: git is not installed or not on PATH.")
            return None
        code, up = git("rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}")
        upstream = up.strip() if code == 0 and up.strip() else "origin/main"
        remote, _, branch = upstream.partition("/")

        code, out = git("ls-remote", remote, f"refs/heads/{branch}")
        if code != 0 or not out.strip():
            self._say("net " + out[:50], f"Cannot reach the remote right now ({out[:120]}).", telegram=False)
            return None
        self._warned = {k for k in self._warned if not k.startswith("net ")}
        new = out.split()[0]

        head = git("rev-parse", "HEAD")[1].strip()
        if new == head or new == _read_bad():
            return None
        if git("fetch", "--quiet", remote, branch)[0] != 0 or git("cat-file", "-e", f"{new}^{{commit}}")[0] != 0:
            return None
        if git("merge-base", "--is-ancestor", new, "HEAD")[0] == 0:
            return None                                   # this copy is ahead of the remote: nothing to take
        if git("merge-base", "--is-ancestor", "HEAD", new)[0] != 0:
            self._say("diverged " + new, "Update not applied: this copy and the remote have diverged "
                      "(local commits not on GitHub).")
            return None

        files = [f for f in git("diff", "--name-only", head, new)[1].splitlines() if f]
        subject = git("log", "-1", "--format=%h %s", new)[1].strip()

        dirty = _dirty()
        if dirty and not _flag("AUTO_UPDATE_FORCE", False):
            self._say("dirty " + new, f"Update {subject} found but NOT applied: this folder has local changes "
                      f"({', '.join(dirty[:5])}). Commit/discard them, or set AUTO_UPDATE_FORCE=true to wipe.")
            return None

        broken = _syntax_error(new, files)
        if broken:
            _mark_bad(new)
            notify(f"⚠️ Update {subject} was NOT applied: syntax error in {broken}. "
                   f"The bot keeps running the previous version.")
            _log(f"syntax error in {broken} ({subject}); commit skipped")
            return None
        return {"old": head, "new": new, "subject": subject, "files": files}

    # --- deploy ----------------------------------------------------------------
    async def _deploy(self, job: dict):
        old, new, subject, files = job["old"], job["new"], job["subject"], job["files"]
        needs_restart = not all(f.startswith(NO_RESTART_PREFIXES) or f.endswith(".md") for f in files)
        await asyncio.to_thread(
            notify,
            f"🔄 New version found: {subject} ({len(files)} file(s)). "
            + ("Deploying and restarting…" if needs_restart else "Applying — no restart needed."),
        )

        ok, out = await asyncio.to_thread(_wipe_to, new)
        if not ok:
            await asyncio.to_thread(_wipe_to, old)
            _mark_bad(new)         # an environment problem: do not retry the same commit every 30 s
            await asyncio.to_thread(notify, f"❌ Update {subject} could not be applied: {out[:200]}. "
                                    f"Previous version restored; skipping this commit.")
            return
        if not needs_restart:
            await asyncio.to_thread(notify, f"✅ Updated to {subject} (no code change, bot keeps running).")
            return

        state = {"previous": old, "target": new, "subject": subject, "files": files,
                 "status": "pending", "at": time.time()}
        if "requirements.txt" in files and not await asyncio.to_thread(_pip):
            await asyncio.to_thread(_rollback_files, state, "installing packages failed")
            return                                          # still running the old code in memory: nothing to restart

        _write_state(state)
        _log(f"restarting into {subject}")
        try:
            await self._shutdown()
        except Exception as e:                              # never block the restart on a tidy-up error
            _log(f"shutdown hook error (continuing): {e!r}")
        _relaunch()
        _exit_now()

    # --- health check of the run that follows a deploy --------------------------
    async def _confirm_pending(self):
        state = _read_state()
        if not state or state.get("status") != "pending":
            return
        deadline = time.time() + HEALTH_S
        while time.time() < deadline and not self._failed():
            await asyncio.sleep(2)
        if self._failed():
            if await asyncio.to_thread(_rollback_files, state, "the new version could not run"):
                try:
                    await self._shutdown()
                except Exception as e:
                    _log(f"shutdown hook error (continuing): {e!r}")
                _relaunch()
                _exit_now()
            return
        _clear_state()
        await asyncio.to_thread(notify, f"✅ Updated to {state.get('subject', '')}. The bot is running.")
        _log("update confirmed healthy")

    # --- main loop ---------------------------------------------------------------
    async def run(self):
        _log(f"auto-update active: checking every {INTERVAL_S}s (AUTO_UPDATE=false in .env turns it off)")
        confirm = asyncio.create_task(self._confirm_pending())     # no-op unless we were just deployed
        try:
            while True:
                await asyncio.sleep(INTERVAL_S)
                try:
                    if not _flag("AUTO_UPDATE", True):
                        continue
                    job = await asyncio.to_thread(self._check)
                    if job:
                        await self._deploy(job)
                except asyncio.CancelledError:
                    raise
                except Exception as e:                         # the updater must never die on one bad cycle
                    _log(f"update check failed: {e!r}")
        finally:
            confirm.cancel()
