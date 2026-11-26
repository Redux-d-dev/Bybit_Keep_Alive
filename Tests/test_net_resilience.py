"""
Isolated checks for the network-resilience helpers in bot.py.
No network, no Telegram, no browser, no real credentials: everything is faked.

Run from the Bybit_Keep_Alive folder:   python Tests/test_net_resilience.py
"""
import asyncio
import os
import sys
from pathlib import Path

# Dummy config BEFORE importing bot (load_dotenv never overrides values that are already set).
os.environ["TELEGRAM_BOT_TOKEN"] = "123456789:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
os.environ["TELEGRAM_CHAT_ID"] = "1"
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import bot  # noqa: E402

_real_sleep = asyncio.sleep


async def _fast_sleep(delay, *a, **k):
    await _real_sleep(0)


asyncio.sleep = _fast_sleep          # outage waits and backoffs run instantly in these tests

notes: list[str] = []


async def _notify(msg, *a, **k):
    notes.append(msg)


async def _call(*a, **k):
    return None


bot.notify = _notify
bot.alert_client.trigger_call = _call


def script_net(*states, default=True):
    """Make network_up() answer from a script, then with `default` forever."""
    seq = list(states)

    async def fake():
        return seq.pop(0) if seq else default

    bot.network_up = fake


class FakePage:
    def __init__(self, fails=0):
        self.fails = fails
        self.calls = 0
        self.url = "https://www.bybit.com/en/p2p"

    async def goto(self, url, wait_until=None):
        self.calls += 1
        if self.fails > 0:
            self.fails -= 1
            raise RuntimeError("net::ERR_INTERNET_DISCONNECTED")


async def t_wait_recovers():
    script_net(False, False, True)
    assert await bot.wait_for_network() is True
    assert not notes, "a short outage must not spam Telegram"


async def t_wait_aborts_on_close():
    script_net(default=False)
    bot.Events.browser_enabled.clear()
    try:
        assert await bot.wait_for_network() is False
    finally:
        bot.Events.browser_enabled.set()


async def t_goto_survives_outage():
    page = FakePage(fails=1)
    script_net(False, True)           # goto fails -> network down -> back -> second goto works
    assert await bot.safe_goto(page, "https://x") is True
    assert page.calls == 2


async def t_goto_real_failure_raises():
    page = FakePage(fails=5)
    script_net(default=True)          # network is fine, so this is a real error: one quick retry, then raise
    try:
        await bot.safe_goto(page, "https://x")
    except RuntimeError:
        assert page.calls == 2
        return
    raise AssertionError("expected RuntimeError")


async def t_run_safe_outage_not_counted():
    state = {"n": 0}

    async def flaky():
        state["n"] += 1
        if state["n"] <= 2:
            raise RuntimeError("boom")

    bot.State.task_failed = False
    script_net(False, True, False, True)   # each crash happens while the network is down, then it returns
    await bot.run_safe("t", flaky)
    assert state["n"] == 3
    assert bot.State.task_failed is False
    assert not any("crashed" in n for n in notes)


async def t_run_safe_real_crash_exhausts():
    state = {"n": 0}

    async def broken():
        state["n"] += 1
        raise RuntimeError("bug")

    bot.State.task_failed = False
    script_net(default=True)
    await bot.run_safe("t", broken)
    assert state["n"] == 3 and bot.State.task_failed is True
    bot.State.task_failed = False


async def t_run_safe_counter_resets_after_healthy_run():
    state = {"n": 0}

    async def crashes_often():
        state["n"] += 1
        if state["n"] <= 5:
            raise RuntimeError("blip")

    old = bot.RUN_SAFE_HEALTHY_SECONDS
    bot.RUN_SAFE_HEALTHY_SECONDS = 0       # every run counts as "healthy for a good while"
    bot.State.task_failed = False
    script_net(default=True)
    try:
        await bot.run_safe("t", crashes_often)
    finally:
        bot.RUN_SAFE_HEALTHY_SECONDS = old
    assert state["n"] == 6 and bot.State.task_failed is False


async def t_login_check():
    calls = {"n": 0}

    async def goto_ok(page, url):
        return True

    bot.safe_goto = goto_ok

    # a) logged in
    async def yes(page):
        return True
    bot.is_logged_in = yes
    script_net(default=True)
    assert await bot.check_login_resilient(object()) is True

    # b) network up, two looks agree -> logged out
    async def no(page):
        calls["n"] += 1
        return False
    bot.is_logged_in = no
    script_net(default=True)
    assert await bot.check_login_resilient(object()) is False and calls["n"] == 2

    # c) first check fails while the network is down, then it returns and the session is fine
    seq = [False, True]

    async def flip(page):
        return seq.pop(0)
    bot.is_logged_in = flip
    script_net(False, True)
    assert await bot.check_login_resilient(object()) is True

    # d) browser close requested while waiting for the network
    bot.is_logged_in = no
    script_net(default=False)
    bot.Events.browser_enabled.clear()
    try:
        assert await bot.check_login_resilient(object()) is None
    finally:
        bot.Events.browser_enabled.set()


async def t_guarded_manager_cleans_up():
    closed = []

    async def boom():
        raise RuntimeError("crash")

    async def fake_close(pause_intent=True):
        closed.append(pause_intent)

    bot.browser_manager = boom
    bot.close_browser_stack = fake_close
    bot.browser_ref["browser"] = object()
    try:
        await bot.browser_manager_guarded()
    except RuntimeError:
        assert closed == [False], closed
        return
    finally:
        bot.browser_ref.pop("browser", None)
    raise AssertionError("expected RuntimeError")


async def t_logging_survives_broken_stdout():
    import auto_update

    class BrokenOut:
        def write(self, s):
            raise OSError(22, "Invalid argument")

        def flush(self):
            raise OSError(22, "Invalid argument")

    real = sys.stdout
    sys.stdout = BrokenOut()
    try:
        auto_update._log("x")
        bot.log("x")
    finally:
        sys.stdout = real


async def main():
    tests = [v for k, v in sorted(globals().items()) if k.startswith("t_")]
    failed = 0
    for t in tests:
        notes.clear()
        try:
            await t()
            print(f"PASS  {t.__name__}")
        except Exception as e:
            failed += 1
            print(f"FAIL  {t.__name__}: {type(e).__name__}: {e}")
    print(f"\n{len(tests) - failed}/{len(tests)} passed")
    sys.exit(1 if failed else 0)


asyncio.run(main())
