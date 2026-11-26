"""
Everything the bot prints or logs is also written to a rotating log file, however the bot was started
(console, pythonw at Windows login, relaunch by the auto-updater, systemd).

  * print(), sys.stdout and sys.stderr (tracebacks included) -> the file, line by line, flushed per line
  * the logging module (aiogram, asyncio, aiohttp, ...)      -> the same file, with timestamp and level
  * a console, when there is one, still gets its copy; a broken or missing console never affects the bot
  * the file rotates (max_bytes x backups) so a long-running headless bot cannot fill the disk

Stdlib only, and imported FIRST by run_local.py / run_vps.py, so even a crash while importing the bot is recorded.
"""
from __future__ import annotations

import atexit
import io
import logging
import os
import stat
import sys
import threading
import time
from logging.handlers import RotatingFileHandler
from pathlib import Path

_TEE_LOGGER = "keepalive.tee"      # private logger that only owns the file handler (never propagates to root)
_busy = threading.local()          # guards against a write that triggers another write on the same thread
_installed: dict | None = None


class _SafeRotatingHandler(RotatingFileHandler):
    """Rotating file that never raises. Windows refuses to rename a file another process still holds (the process
    being replaced during a relaunch): then it keeps writing to the current file and retries the rotation later."""

    _retry_at = 0.0

    def shouldRollover(self, record):
        if time.monotonic() < self._retry_at:
            return False
        return super().shouldRollover(record)

    def doRollover(self):
        try:
            super().doRollover()
        except OSError:
            self._retry_at = time.monotonic() + 60.0
            if self.stream is None:
                self.stream = self._open()

    def handleError(self, record):
        pass


class _Tee:
    """Stands in for sys.stdout / sys.stderr: complete lines go to the log file, and to the console if there is one."""

    encoding = "utf-8"
    errors = "replace"

    def __init__(self, logger: logging.Logger, mirror):
        self._logger = logger
        self._mirror = mirror              # the real console stream, or None
        self._buf = ""
        self._lock = threading.Lock()

    def _emit(self, line: str):
        try:
            self._logger.info(line)
        except Exception:
            pass

    def write(self, s):
        if isinstance(s, (bytes, bytearray)):
            s = bytes(s).decode("utf-8", "replace")
        elif not isinstance(s, str):
            s = str(s)
        if not s:
            return 0
        if not getattr(_busy, "on", False):
            _busy.on = True
            try:
                with self._lock:
                    parts = (self._buf + s).split("\n")
                    self._buf = parts.pop()          # the unfinished last line waits for its newline
                for line in parts:
                    self._emit(line.rstrip("\r"))
            finally:
                _busy.on = False
        if self._mirror is not None:
            try:
                self._mirror.write(s)
            except Exception:
                pass                                 # a broken console must never reach the bot
        return len(s)

    def writelines(self, lines):
        for line in lines:
            self.write(line)

    def flush(self):
        with self._lock:
            pending, self._buf = self._buf, ""
        if pending:
            self._emit(pending)
        if self._mirror is not None:
            try:
                self._mirror.flush()
            except Exception:
                pass

    def isatty(self) -> bool:
        try:
            return bool(self._mirror is not None and self._mirror.isatty())
        except Exception:
            return False

    def writable(self) -> bool:
        return True

    def readable(self) -> bool:
        return False

    def fileno(self):
        if self._mirror is not None:
            return self._mirror.fileno()
        raise io.UnsupportedOperation("no underlying file descriptor")

    def __getattr__(self, name):
        mirror = self.__dict__.get("_mirror")
        if mirror is not None and not name.startswith("__"):
            return getattr(mirror, name)
        raise AttributeError(name)


def _mirror_for(stream, mode: str):
    """The console stream to keep copying to, or None. 'tty': only a real console. 'stream': also pipes/sockets
    (journald); a regular file is never mirrored, it is most likely the log itself."""
    if stream is None:
        return None
    try:
        if stream.isatty():
            return stream
        if mode == "stream" and not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            return stream
    except Exception:
        pass
    return None


def install(log_path, *, max_bytes: int = 5 * 1024 * 1024, backups: int = 10, level: int = logging.INFO,
            mirror: str = "tty") -> Path:
    """Send stdout, stderr and the logging module to `log_path` (rotating). Raises OSError if the file cannot be
    opened, so the caller can fall back. Safe to call twice."""
    global _installed
    if _installed is not None:
        return _installed["path"]
    path = Path(log_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    handler = _SafeRotatingHandler(path, maxBytes=max_bytes, backupCount=backups, encoding="utf-8")
    handler.setFormatter(logging.Formatter("%(message)s"))
    tee_logger = logging.getLogger(_TEE_LOGGER)
    tee_logger.handlers = [handler]
    tee_logger.setLevel(logging.INFO)
    tee_logger.propagate = False

    root = logging.getLogger()
    _installed = {
        "path": path, "handler": handler, "stdout": sys.stdout, "stderr": sys.stderr,
        "root_handlers": list(root.handlers), "root_level": root.level,
    }
    sys.stdout = _Tee(tee_logger, _mirror_for(sys.stdout, mirror))
    sys.stderr = _Tee(tee_logger, _mirror_for(sys.stderr, mirror))
    logging.basicConfig(level=level, stream=sys.stderr, force=True,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    atexit.register(flush)
    tee_logger.info(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] ===== process start (pid {os.getpid()}, "
                    f"{Path(sys.executable).name}, args: {' '.join(sys.argv[1:]) or '-'}) -> {path}")
    return path


def flush():
    for stream in (sys.stdout, sys.stderr):
        if isinstance(stream, _Tee):
            stream.flush()


def uninstall():
    """Undo install() (used by the tests)."""
    global _installed
    info = _installed
    if info is None:
        return
    flush()
    sys.stdout, sys.stderr = info["stdout"], info["stderr"]
    root = logging.getLogger()
    for h in list(root.handlers):
        root.removeHandler(h)
    for h in info["root_handlers"]:
        root.addHandler(h)
    root.setLevel(info["root_level"])
    logging.getLogger(_TEE_LOGGER).removeHandler(info["handler"])
    info["handler"].close()
    _installed = None
