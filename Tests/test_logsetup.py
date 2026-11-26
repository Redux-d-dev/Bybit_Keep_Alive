"""
Isolated checks for logsetup.py (no bot, no network).
Run from the Bybit_Keep_Alive folder:   python Tests/test_logsetup.py
"""
import io
import logging
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import logsetup  # noqa: E402


class FakeTTY:
    def __init__(self, fail=None):
        self.data = []
        self.fail = fail

    def isatty(self):
        return True

    def write(self, s):
        if self.fail:
            raise self.fail
        self.data.append(s)
        return len(s)

    def flush(self):
        if self.fail:
            raise self.fail

    def text(self):
        return "".join(self.data)


def t_everything_reaches_the_file(d):
    tty = FakeTTY()
    sys.stdout = sys.stderr = tty
    f = d / "run.log"
    logsetup.install(f)
    print("hello \u2713")
    sys.stderr.write("Traceback line\n")
    logging.getLogger("aiogram.test").warning("polling conflict")
    logsetup.flush()
    text = f.read_text("utf-8")
    assert "hello \u2713" in text and "Traceback line" in text, text
    assert "WARNING aiogram.test: polling conflict" in text, text
    assert text.count("hello") == 1, text
    assert "hello" in tty.text(), "the console must still get its copy"


def t_no_duplicate_when_stdout_is_the_log_file(d):
    f = d / "run.log"
    stream = open(f, "a", encoding="utf-8")
    sys.stdout = sys.stderr = stream
    try:
        logsetup.install(f, mirror="stream")
        print("only once")
        logsetup.flush()
        text = f.read_text("utf-8")
        assert text.count("only once") == 1, text
    finally:
        logsetup.uninstall()
        stream.close()


def t_broken_console_never_raises(d):
    sys.stdout = FakeTTY(fail=OSError(22, "Invalid argument"))
    sys.stderr = FakeTTY(fail=UnicodeEncodeError("charmap", "x", 0, 1, "bad"))
    f = d / "run.log"
    logsetup.install(f)
    print("still logged", flush=True)
    sys.stderr.write("err still logged\n")
    sys.stdout.flush()
    text = f.read_text("utf-8")
    assert "still logged" in text and "err still logged" in text, text


def t_rotation_keeps_files(d):
    sys.stdout = sys.stderr = io.StringIO()
    f = d / "run.log"
    logsetup.install(f, max_bytes=300, backups=2)
    for i in range(60):
        print(f"line number {i:03d} " + "x" * 20)
    logsetup.flush()
    names = sorted(p.name for p in d.iterdir())
    assert "run.log.1" in names and "run.log.2" in names and "run.log.3" not in names, names
    assert "line number 059" in f.read_text("utf-8")


def t_blocked_rotation_does_not_lose_lines(d):
    sys.stdout = sys.stderr = io.StringIO()
    f = d / "run.log"
    logsetup.install(f, max_bytes=100, backups=2)

    def refuse(source, dest):
        raise PermissionError(13, "file is in use")

    logsetup._installed["handler"].rotate = refuse
    for i in range(20):
        print(f"keep me {i:02d} " + "y" * 20)
    logsetup.flush()
    text = f.read_text("utf-8")
    assert all(f"keep me {i:02d}" in text for i in range(20)), text


def t_isatty_reflects_console(d):
    sys.stdout = FakeTTY()
    sys.stderr = io.StringIO()
    logsetup.install(d / "run.log")
    assert sys.stdout.isatty() is True and sys.stderr.isatty() is False


def t_partial_line_is_kept_on_flush(d):
    sys.stdout = sys.stderr = io.StringIO()
    f = d / "run.log"
    logsetup.install(f)
    sys.stdout.write("no newline")
    sys.stdout.flush()
    assert "no newline" in f.read_text("utf-8")


def run(name, fn):
    real_out, real_err = sys.stdout, sys.stderr
    err = None
    with tempfile.TemporaryDirectory() as d:
        try:
            fn(Path(d))
        except Exception as e:
            err = e
        finally:
            logsetup.uninstall()
            sys.stdout, sys.stderr = real_out, real_err
    print((f"FAIL  {name}: {type(err).__name__}: {err}") if err else f"PASS  {name}")
    return err is None


if __name__ == "__main__":
    tests = [(k, v) for k, v in sorted(globals().items()) if k.startswith("t_")]
    results = [run(k, v) for k, v in tests]
    print(f"\n{sum(results)}/{len(results)} passed")
    sys.exit(0 if all(results) else 1)
