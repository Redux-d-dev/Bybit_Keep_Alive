import asyncio
import random
import time
import os
import io
import json
import logging
import aiohttp
import qrcode
from pathlib import Path
from datetime import datetime
from dataclasses import dataclass
from patchright.async_api import async_playwright   # Patchright = Playwright with the automation leaks patched out
from aiogram import Bot, Dispatcher, Router
from aiogram.types import Message, ReplyKeyboardMarkup, KeyboardButton, BufferedInputFile
from dotenv import load_dotenv
from session_store import SessionStore, SessionStoreConfigError
from bybit_qr import QRLogin, QRError, QR_POLL_MIN, QR_POLL_MAX, QR_EXPIRED_CODES
from bybit_link import link


load_dotenv()

# ── CONFIG ────────────────────────────────────────────────────────────────────
# ── HOST PROFILE ──────────────────────────────────────────────────────────────
# Everything host-specific (VPS vs local Windows) is passed in by the launcher:
#   run_vps.py   -> VPS profile   (systemd restart marker, startup phone call)
#   run_local.py -> local profile (Windows startup manager, no restart marker)
@dataclass(frozen=True)
class HostProfile:
    name: str                          # "vps" | "local"
    label: str = ""                    # human wording used in messages
    restart_marker: Path | None = None # scheduled-restart marker file (VPS/systemd only)
    startup_call: bool = True          # phone call on a genuine process start
    auto_update: bool = False          # follow GitHub and redeploy itself (local host only; the VPS has GitHub Actions)

HOST = HostProfile(name="local", label="local machine", startup_call=False)  # replaced by main(host)

# The Bybit session lives in memory and (encrypted) in MongoDB — see session_store.py
store = SessionStore()

BOT_STATE_FILE = "bybit_bot_state.json"   # persists user intent (running/browser_enabled) across restarts
BYBIT_P2P_URL = "https://www.bybit.com/en/p2p/merchant-admin/backlog"
FALLBACK_URL  = "https://www.bybit.com/en/p2p/buy/BTC/NGN"


MIN_INTERVAL  = 25 * 60   # 25 minutes
MAX_INTERVAL  = 40 * 60   # 40 minutes

BROWSER_RECYCLE_SECONDS = 12 * 60 * 60   # internal recycle: close & relaunch browser stack every 12h
RUN_SAFE_MAX_RETRIES    = 3              # how many times run_safe restarts a crashed task
BROWSER_ENABLED_CHECK_INTERVAL = 30      # how often the recycle-sleep wakes to check for a close request
RUN_SAFE_HEALTHY_SECONDS = 10 * 60       # a task that ran this long before crashing starts its crash count again from zero
RUN_SAFE_BACKOFF_MAX     = 120           # cap (seconds) of the growing pause between crash restarts

# Network awareness: the host can lose its connection at any time (see the NETWORK AWARENESS helpers)
NET_PROBE_URLS          = ("https://api.telegram.org", "https://www.bybit.com", "https://www.cloudflare.com", "https://www.google.com/generate_204")
NET_PROBE_TIMEOUT       = 5     # seconds per probe round (all probes run in parallel)
NET_WAIT_MAX_BACKOFF    = 60    # while the network is down, probe every 5s growing to this cap (seconds)
NET_OUTAGE_NOTIFY_AFTER = 120   # tell Telegram about an outage only once it lasted at least this long (seconds)

BOT_TOKEN     = os.getenv("TELEGRAM_BOT_TOKEN")
CHAT_ID       = int(os.getenv("TELEGRAM_CHAT_ID"))

# Marker file written by the systemd scheduled-restart service right before
# it restarts the bot. On boot, the bot checks for this file to tell the
# difference between a genuine startup (crash/reboot/manual) and a routine
# scheduled restart — only the former sends a phone call.
# (the marker path itself now comes from the launcher: HostProfile.restart_marker in run_vps.py)

# ── QR LOGIN ──────────────────────────────────────────────────────────────────
QR_LIFETIME_S    = 5 * 60   # lifetime of one QR code
QR_MAX_ATTEMPTS  = 3        # QR codes sent per login run; after the last one expires the bot pauses and calls
# ─────────────────────────────────────────────────────────────────────────────

# ── ALERT GATEWAY (phone call trigger) ──────────────────────────────────────
class alert_client:
    log = logging.getLogger(__name__)

    ALERT_GATEWAY_URL     = os.getenv("ALERT_GATEWAY_URL", "https://redux-server-api.onrender.com/caller")
    ALERT_INTERNAL_SECRET = os.getenv("CALLER_INTERNAL_SECRET", "change-me-please")
    ALERT_DEVICE_ID       = os.getenv("ALERT_DEVICE_ID", "redux-phone-1")

    _session: aiohttp.ClientSession | None = None

    @classmethod
    def _get_session(cls) -> aiohttp.ClientSession:
        if cls._session is None or cls._session.closed:
            cls._session = aiohttp.ClientSession()
        return cls._session

    @classmethod
    async def trigger_call(
        cls,
        source: str,
        error_signature: str,
        message: str,
        severity: str = "critical",
        max_retries: int = 1,
    ):
        payload = {
            "source": source,
            "error_signature": error_signature,
            "message": message,
            "severity": severity,
            "max_retries": max_retries,
            "device_id": cls.ALERT_DEVICE_ID,
        }

        try:
            session = cls._get_session()
            async with session.post(
                f"{cls.ALERT_GATEWAY_URL}/trigger-call",
                json=payload,
                headers={"x-internal-secret": cls.ALERT_INTERNAL_SECRET},
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                if resp.status != 200:
                    body = await resp.text()
                    cls.log.error(f"[alert_client] trigger-call failed [{resp.status}]: {body}")
                    return
                print("[alert_client] trigger-call success")
        except Exception as e:
            cls.log.error(f"[alert_client] trigger-call error: {e}")

    @classmethod
    async def close(cls):
        if cls._session and not cls._session.closed:
            await cls._session.close()
# ─────────────────────────────────────────────────────────────────────────────


# ── STATE ─────────────────────────────────────────────────────────────────────
class State:
    # User intent — paused or running (drives session_task existence)
    running: bool = True
    # Keepalive counters
    last_refresh: datetime | None = None
    refresh_count: int = 0
    # Bybit login state (independent of pause/browser control)
    session_alive: bool = True
    started_at: datetime | None = None
    # Prevents alert spam across systemd restarts
    expiry_alerted: bool = False
    # The currently running keepalive task (or None when paused/closed)
    session_task: asyncio.Task | None = None
    # Whether the browser stack is physically open — set/cleared by
    # launch_browser_stack / close_browser_stack. Drives the keyboard label
    # and guards double-open / double-close taps.
    browser_opened: bool = False
    # Set when a top-level task exhausted its restarts; the auto-updater reads it to roll back a bad deploy
    task_failed: bool = False
# Live references to the current browser stack — read by pause/resume handlers
# so they can attach a new session_task to the same page/context without
# needing a full browser relaunch.
browser_ref = {
    "playwright": None,
    "browser":    None,
    "context":    None,
    "page":       None,
}

class Events:
    # Set   -> browser_manager should launch/keep the browser running.
    # Clear -> browser should be fully closed and stay down.
    browser_enabled: asyncio.Event = asyncio.Event()
    # Set by launch_browser_stack() once Chrome is genuinely up.
    # Cleared by close_browser_stack() so the next Open starts fresh.
    # Awaited by the Open handler to confirm before replying.
    browser_launched: asyncio.Event = asyncio.Event()
    # Set when the Aggregator reports Bybit refused the session: keepalive_loop checks the login right away.
    recheck: asyncio.Event = asyncio.Event()
# ─────────────────────────────────────────────────────────────────────────────

bot    = Bot(token=BOT_TOKEN)
router = Router()
dp = Dispatcher()
dp.include_router(router)


# ── KEYBOARD (built dynamically from state/memory on every render) ──────────
def get_keyboard() -> ReplyKeyboardMarkup:
    pause_label   = "⏸ Pause" if State.running else "▶️ Resume"
    browser_label = "🔴 Close Browser" if State.browser_opened else "🟢 Open Browser"
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text=pause_label), KeyboardButton(text=browser_label)],
            [KeyboardButton(text="📊 Status")],
        ],
        resize_keyboard=True,
        persistent=True,
    )
# ─────────────────────────────────────────────────────────────────────────────


def log(msg: str):
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    try:
        print(f"[{ts}] {msg}")
    except (OSError, ValueError):
        pass          # a broken or closed stdout must never crash the task that is logging


# ── PERSISTED INTENT (survives restarts) ─────────────────────────────────────
# Only stores the user's last deliberate choice — not live counters like
# refresh_count or last_refresh, which naturally reset on a fresh process.
def load_persisted_intent() -> dict:
    defaults = {"browser_enabled": True, "running": True}
    if Path(BOT_STATE_FILE).exists():
        try:
            with open(BOT_STATE_FILE, "r") as f:
                saved = json.load(f)
            defaults.update({k: saved[k] for k in defaults if k in saved})
        except Exception as e:
            log(f"[!] Failed to read {BOT_STATE_FILE}, using defaults: {e}")
    return defaults


def save_persisted_intent():
    try:
        with open(BOT_STATE_FILE, "w") as f:
            json.dump({
                "browser_enabled": Events.browser_enabled.is_set(),
                "running": State.running,
            }, f, indent=4)
    except Exception as e:
        log(f"[!] Failed to write {BOT_STATE_FILE}: {e}")


def apply_persisted_intent():
    """Loads bybit_bot_state.json and sets browser_enabled accordingly.
    Must run before browser_manager starts. The 'running' (pause) intent is
    applied separately, inside browser_manager, right after a successful
    login — since there's no session_task to pause/resume until then."""
    intent = load_persisted_intent()
    if intent["browser_enabled"]:
        Events.browser_enabled.set()
    else:
        Events.browser_enabled.clear()
    State.running = intent["running"]
    log(f"[i] Restored last known state -> browser_enabled={intent['browser_enabled']}, running={intent['running']}")
    return intent



async def notify(msg: str):
    try:
        await bot.send_message(
            chat_id=CHAT_ID,
            text=msg,
            reply_markup=get_keyboard()
        )
    except Exception as e:
        log(f"[Telegram ERROR] {e}")


async def send_telegram_raw(msg: str):
    """Send via aiohttp — used when bot loop isn't running yet."""
    if not BOT_TOKEN or not CHAT_ID:
        return
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    try:
        async with aiohttp.ClientSession() as session:
            await session.post(url, json={
                "chat_id": CHAT_ID,
                "text": msg
            })
    except Exception as e:
        log(f"[Telegram ERROR] {e}")


# ── AGGREGATOR LINK (outbound WebSocket, see bybit_link.py; off unless LINK_URL is set) ──
# Every place that changes the Bybit login state calls link.set_logged_in(True/False) so the Aggregator (Render) knows
# whether it may send requests. Events.recheck lets the Aggregator wake keepalive_loop early when Bybit rejected the
# session. Keep these calls in step with any change to the login/recycle flow.
async def _on_link_rejected():
    log("[!] Aggregator reports Bybit rejected the session - checking the login now.")
    await notify("⚠️ The Aggregator says Bybit rejected the session. Checking the login now.")
    Events.recheck.set()


link.configure(get_context=lambda: browser_ref.get("context"), log=log, on_rejected=_on_link_rejected)


# ── NETWORK AWARENESS ─────────────────────────────────────────────────────────
# The host can lose its connection at any time. Every network-dependent step goes through these helpers, so an outage
# is waited out quietly (no crash count, no false "session dead", no QR code, no phone call) and work resumes by itself.
async def network_up() -> bool:
    """True if any probe URL answers with an HTTP response (any status). Probes run in parallel: worst case ~NET_PROBE_TIMEOUT s."""
    async def _probe(session: aiohttp.ClientSession, url: str) -> bool:
        try:
            async with session.head(url, allow_redirects=False):
                return True
        except Exception:
            return False

    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=NET_PROBE_TIMEOUT)) as session:
            return any(await asyncio.gather(*(_probe(session, url) for url in NET_PROBE_URLS)))
    except Exception:
        return False


async def wait_for_network(watch_browser: bool = True) -> bool:
    """Returns True as soon as the network answers (at once if it already does). Returns False only when watch_browser is
    on and a browser-close request arrives while waiting - the caller then stands down."""
    if await network_up():
        return True
    down_since = time.monotonic()
    log("[net] Network is DOWN - waiting for it to return (no restarts, no alerts meanwhile).")
    delay = 5
    while True:
        if watch_browser and not Events.browser_enabled.is_set():
            log("[net] Browser close requested while waiting for the network - standing down.")
            return False
        await asyncio.sleep(delay)
        if await network_up():
            break
        delay = min(delay * 2, NET_WAIT_MAX_BACKOFF)
    down_for = int(time.monotonic() - down_since)
    log(f"[net] Network is back after {down_for}s.")
    if down_for >= NET_OUTAGE_NOTIFY_AFTER:
        await notify(f"🌐 Connection was down for {down_for // 60}m {down_for % 60}s and is back. Resuming normally.")
    return True


async def safe_goto(page, url: str) -> bool:
    """page.goto that survives network loss. True = page loaded. False = a browser-close request arrived while waiting.
    A failure while the network is up is retried once after a short pause (a connection that just came back often fails
    its first request), then re-raised so run_safe treats it as a real crash."""
    quick_retries = 0
    while True:
        try:
            await page.goto(url, wait_until="domcontentloaded")
            return True
        except Exception as e:
            if await network_up():
                if quick_retries >= 1:
                    raise
                quick_retries += 1
                log(f"[net] Navigation failed ({type(e).__name__}) but the network is up - retrying once.")
                await asyncio.sleep(3)
                continue
            log(f"[net] Navigation failed ({type(e).__name__}) and the network is down.")
            if not await wait_for_network():
                return False
            quick_retries = 0


async def check_login_resilient(page) -> bool | None:
    """is_logged_in(), but a connection problem is never reported as a logged-out session.
    True = logged in. False = logged out (network up and two looks agree). None = a browser-close request arrived
    while waiting for the network."""
    looked_again = False
    while True:
        if await is_logged_in(page):
            return True
        if await network_up():
            if looked_again:
                return False
            looked_again = True
            log("[~] Login check failed - looking once more before judging (a slow page load looks like a logged-out one).")
            await asyncio.sleep(15)
        else:
            log("[net] Login check failed while the network is down - waiting for it, then checking again.")
            if not await wait_for_network():
                return None
            looked_again = False
        if not await safe_goto(page, BYBIT_P2P_URL):
            return None
        await asyncio.sleep(4)


# ── RUN SAFE ──────────────────────────────────────────────────────────────────
async def run_safe(name: str, coro_func, *args, max_retries: int = RUN_SAFE_MAX_RETRIES):
    """
    Wraps a top-level task (browser_manager, start_telegram, etc.) so that if
    it raises, we log it, notify + call, and restart it — up to max_retries
    times. CancelledError is never swallowed, so Pause can still cancel a
    running session_task cleanly without triggering a "crash" restart.
    """
    attempt = 0
    while attempt < max_retries:
        started = time.monotonic()
        try:
            await coro_func(*args)
            # Normal return (not expected for infinite loops, but handle it
            # gracefully rather than looping forever on a no-op).
            log(f"[i] {name} exited normally.")
            return
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if not await network_up():
                # Lost connection, not a code crash: wait it out, restart, and do not count it against the retries.
                log(f"[net] {name} stopped ({type(e).__name__}: {e}) while the network is down - waiting, then restarting (not counted).")
                await wait_for_network(watch_browser=False)
                await asyncio.sleep(2)
                continue
            if time.monotonic() - started >= RUN_SAFE_HEALTHY_SECONDS:
                attempt = 0     # it ran healthy for a good while: a new incident, not a crash loop
            attempt += 1
            log(f"[!] {name} crashed (attempt {attempt}/{max_retries}): {e}")
            await notify(f"⚠️ {name} crashed (attempt {attempt}/{max_retries}):\n{e}")
            await alert_client.trigger_call(
                source="bybit-keepalive",
                error_signature=f"{name}_crash",
                message=f"{name} crashed (attempt {attempt}/{max_retries}): {e}",
                severity="critical",
            )
            if attempt >= max_retries:
                State.task_failed = True
                log(f"[!] {name} failed {max_retries} times — giving up. Manual intervention needed.")
                await notify(f"🔴 {name} has failed {max_retries} times and will NOT restart automatically.")
                await alert_client.trigger_call(
                    source="bybit-keepalive",
                    error_signature=f"{name}_exhausted",
                    message=f"{name} failed {max_retries} times in a row and will not restart automatically.",
                    severity="critical",
                )
                return
            await asyncio.sleep(min(10 * 2 ** (attempt - 1), RUN_SAFE_BACKOFF_MAX))


# ── SESSION ───────────────────────────────────────────────────────────────────
async def save_cookies(context):
    """Memory first, then encrypted into MongoDB. A DB failure never loses the live session."""
    cookies = await context.cookies()
    db_ok, err = await store.save(cookies)
    if db_ok:
        log("[+] Session cookies saved (memory + encrypted DB).")
    else:
        log(f"[!] Session kept in memory but DB save FAILED: {err}")
        await notify(f"⚠️ Session updated in memory but saving to MongoDB failed:\n{err}")
    State.expiry_alerted = False


async def load_cookies(context):
    """Inject the in-memory session (loaded from MongoDB at startup) into the browser."""
    if store.cookies:
        await context.add_cookies(store.cookies)
        log("[+] Session cookies loaded (from memory).")
        return True
    log("[!] No session available in memory.")
    return False


# ── LOGIN CHECK ───────────────────────────────────────────────────────────────
async def is_logged_in(page) -> bool:
    if "login" in page.url.lower():
        return False
    try:
        await page.wait_for_selector(".p2p__nickName--wrap", timeout=10000)
        return True
    except Exception:
        return False


# ── QR LOGIN ─────────────────────────────────────────────────────────────────
async def qr_login(context) -> bool:
    """
    Bybit QR re-login (flow ported from the working Order Aggregator).
    Sends up to QR_MAX_ATTEMPTS QR codes to Telegram, each valid QR_LIFETIME_S seconds; an expired or
    superseded QR photo is deleted from the chat. On a confirmed scan the cookies Bybit handed out are
    injected into the Playwright context and the login is verified on the P2P page before saving.
    Returns True on success. Returns False if the browser was closed mid-wait, or if no QR was scanned
    (then browser_enabled is cleared: the browser closes, Keep-Alive pauses, and you get a phone call;
    tap Open Browser to try again).
    """
    link.set_logged_in(False)
    log("[QR] Starting QR login flow...")
    await notify(
        "🔐 Bybit session expired.\n"
        f"Scan the QR below with your Bybit app to log back in (up to {QR_MAX_ATTEMPTS} codes, "
        f"{QR_LIFETIME_S // 60} min each)."
    )
    await alert_client.trigger_call(
        source="bybit-keepalive",
        error_signature="session_expired",
        message="Bybit P2P session expired. QR code sent to Telegram for re-login.",
        severity="critical",
    )

    async def _send_qr(code_content: str, attempt: int) -> int | None:
        qr = qrcode.QRCode(error_correction=qrcode.constants.ERROR_CORRECT_H, box_size=10, border=4)
        qr.add_data(code_content)
        qr.make(fit=True)
        img = qr.make_image(fill_color="black", back_color="white").convert("RGB")
        buf = io.BytesIO()
        img.save(buf, format="PNG")
        buf.seek(0)
        try:
            sent = await bot.send_photo(
                chat_id=CHAT_ID,
                photo=BufferedInputFile(buf.read(), filename="bybit_qr.png"),
                caption=(f"📱 Scan this QR with your Bybit app to restore the session.\n"
                         f"QR {attempt}/{QR_MAX_ATTEMPTS} · expires in {QR_LIFETIME_S // 60} minutes."),
                reply_markup=get_keyboard(),
            )
            log(f"[QR] QR {attempt}/{QR_MAX_ATTEMPTS} sent to Telegram.")
            return sent.message_id
        except Exception as e:
            log(f"[QR] Failed to send QR to Telegram: {e}")
            return None

    async def _delete(message_id: int | None):
        if not message_id:
            return
        try:
            await bot.delete_message(chat_id=CHAT_ID, message_id=message_id)
        except Exception as e:
            log(f"[QR] Could not delete QR message: {e}")

    async def _attempt(qr: QRLogin, attempt: int):
        """One QR. Returns ("ok", cookies) | ("expired", None) | ("aborted", None)."""
        uuid, code_content = await qr.generate()
        message_id = await _send_qr(code_content, attempt)
        try:
            elapsed, last_code = 0, None
            while elapsed < QR_LIFETIME_S:
                if not Events.browser_enabled.is_set():
                    log("[QR] Browser close requested during QR login — aborting.")
                    return "aborted", None
                interval = random.randint(QR_POLL_MIN, QR_POLL_MAX)
                await asyncio.sleep(interval)
                elapsed += interval
                try:
                    code, result, token_header = await qr.status(uuid)
                except (aiohttp.ClientError, asyncio.TimeoutError, QRError) as e:
                    log(f"[QR] Poll error: {e}")
                    continue
                if code != last_code:
                    log(f"[QR] Status: {last_code} → {code}")
                    last_code = code
                if code == "200":
                    return "ok", qr.build_cookies(result, token_header)
                if code in QR_EXPIRED_CODES:
                    log("[QR] Bybit reports this QR as expired/invalid.")
                    return "expired", None
            return "expired", None
        finally:
            await _delete(message_id)        # a used/expired QR never stays in the chat

    qr_run = QRLogin()
    await qr_run.open()
    try:
        cookies = None
        for attempt in range(1, QR_MAX_ATTEMPTS + 1):
            outcome, cookies = await _attempt(qr_run, attempt)
            if outcome == "aborted":
                return False
            if outcome == "ok":
                break
            log(f"[QR] QR {attempt}/{QR_MAX_ATTEMPTS} expired without a scan.")
            if attempt < QR_MAX_ATTEMPTS:
                await notify(f"⌛ QR expired. A fresh one is on its way ({attempt + 1}/{QR_MAX_ATTEMPTS}).")
        else:
            log(f"[QR] None of the {QR_MAX_ATTEMPTS} QR codes was scanned — pausing.")
            await notify(
                f"⌛ None of the {QR_MAX_ATTEMPTS} QR codes was scanned.\n"
                "Browser closed and Keep-Alive paused — you appear OFFLINE. Tap 🟢 Open Browser to try again."
            )
            await alert_client.trigger_call(
                source="bybit-keepalive",
                error_signature="session_auth_timeout",
                message="Bybit QR re-login not scanned. Keep-Alive paused and browser closed.",
                severity="critical",
            )
            Events.browser_enabled.clear()
            return False
    finally:
        await qr_run.close()

    log("[QR] ✅ Scan confirmed! Injecting cookies...")
    await context.add_cookies(cookies)
    page = browser_ref.get("page")
    if page:
        for _ in range(2):
            await page.goto(BYBIT_P2P_URL, wait_until="domcontentloaded")
            await asyncio.sleep(4)
            if await is_logged_in(page):
                await save_cookies(context)
                link.set_logged_in(True)
                await notify("✅ QR scan confirmed. Session restored — resuming keep-alive.")
                log("[QR] Session saved and confirmed on P2P page.")
                return True
        log("[QR] ⚠️ Cookies injected but login not confirmed on P2P page.")
        await notify("⚠️ QR scan confirmed, but the P2P page did not show a logged-in account.")
    return True


# ── MANUAL LOGIN (dead code — kept for reference) ─────────────────────────────
async def manual_login(page, context):
    """
    On VPS: login happens LIVE, in this same browser, via noVNC/VNC.
    We just wait here until is_logged_in() becomes true, then save cookies.

    IMPORTANT: never close this tab manually inside the VNC session.

    Also bails out early if the user requests a browser close mid-wait, so
    a "Close Browser" tap doesn't get stuck behind a login poll loop.
    """
    if HOST.name == "vps":
        if not State.expiry_alerted:
            msg = (
                "🔴 Bybit session EXPIRED / not logged in.\n\n"
                "To fix:\n"
                "1. SSH tunnel in: ssh -L 6080:localhost:6080 <user>@<vps_ip>\n"
                "2. Open http://localhost:6080/vnc.html in your browser\n"
                "3. Log in live in the Chrome window (this same session)\n"
                "4. It will detect login automatically and resume — no restart needed"
            )
            await notify(msg)
            State.expiry_alerted = True
            log("[!] Session expired on VPS. Telegram alert sent (won't repeat until resolved).")

            await alert_client.trigger_call(
                source="bybit-keepalive",
                error_signature="session_expired",
                message="Bybit P2P session expired. Live login required via noVNC.",
                severity="critical",
            )

        log("[!] Waiting for live login via noVNC... polling every 60s.")
        await page.goto(BYBIT_P2P_URL, wait_until="domcontentloaded")

        POLL_INTERVAL   = 60
        RECALL_INTERVAL = 30 * 60
        waited = 0

        while not await is_logged_in(page):
            if not Events.browser_enabled.is_set():
                log("[i] Browser close requested during login wait — aborting manual_login.")
                return
            await asyncio.sleep(POLL_INTERVAL)
            waited += POLL_INTERVAL

            if waited >= RECALL_INTERVAL:
                waited = 0
                log("[!] Still not logged in after wait window — escalating with another call.")
                await notify("🔴 Still OFFLINE — Bybit session not yet restored. Reminder call incoming.")
                await alert_client.trigger_call(
                    source="bybit-keepalive",
                    error_signature="session_expired_unresolved",
                    message="Bybit P2P session still not restored after 10+ minutes. Live login still required.",
                    severity="critical",
                )

            try:
                await page.goto(BYBIT_P2P_URL, wait_until="domcontentloaded")
            except Exception:
                pass

        log("[✓] Live login detected on VPS.")
        await save_cookies(context)
        await notify("✅ Live login detected. Session restored — resuming keep-alive.")
        return

    # Local (laptop) path — unchanged
    log("[!] Not logged in. Please log in manually in the browser window.")
    log("[!] Press ENTER here once you are fully logged in.")
    await page.goto(BYBIT_P2P_URL, wait_until="domcontentloaded")
    input()
    await save_cookies(context)


# ── KEEPALIVE LOOP ────────────────────────────────────────────────────────────
async def keepalive_loop(page, context):
    """
    Runs the refresh cycle + login-wait recovery. This is the coroutine that
    gets wrapped as State.session_task — Pause cancels it, Resume recreates
    it. No internal "running" flag check needed anymore since Pause now
    controls this at the task level.
    """
    log("[+] Keep-alive loop started. Account is now ONLINE.")
    State.started_at = datetime.now()
    await notify("✅ Bybit Keep-Alive started.\nYour P2P account is ONLINE.")

    while True:
        interval = random.randint(MIN_INTERVAL, MAX_INTERVAL)
        log(f"[~] Next refresh in {interval // 60}m {interval % 60}s")
        try:
            await asyncio.wait_for(Events.recheck.wait(), interval)   # sleeps, but the Aggregator can wake it early
        except asyncio.TimeoutError:
            pass
        Events.recheck.clear()

        if not State.browser_opened:
            log("[i] Browser closed remotely — continuing.")
            continue

        State.refresh_count += 1
        log(f"[*] Refreshing page (#{State.refresh_count})...")

        if not await safe_goto(page, FALLBACK_URL):
            continue                       # browser close requested while waiting for the network
        await asyncio.sleep(2)
        if not await safe_goto(page, BYBIT_P2P_URL):
            continue
        await asyncio.sleep(3)

        login_state = await check_login_resilient(page)   # a dropped connection is never judged as a dead session
        if login_state is None:
            continue                       # browser close requested while waiting for the network

        if login_state:
            State.session_alive = True
            State.last_refresh  = datetime.now()
            link.set_logged_in(True)
            log(f"[✓] Still ONLINE. Refresh #{State.refresh_count} successful.")
        else:
            log("[!] Session looks dead. Trying cookie reload...")
            await load_cookies(context)
            if not await safe_goto(page, BYBIT_P2P_URL):
                continue
            await asyncio.sleep(5)

            if await is_logged_in(page):
                State.session_alive = True
                State.last_refresh  = datetime.now()
                link.set_logged_in(True)
                log("[✓] Session recovered via cookie reload.")
            else:
                if not await network_up():
                    log("[net] Network dropped during the recovery attempt - not a dead session, waiting for the network.")
                    await wait_for_network()
                    Events.recheck.set()   # look at the session again right away once the network is back
                    continue
                State.session_alive = False
                log("[!] Session DEAD. Starting QR re-login...")
                if await qr_login(context):
                    State.session_alive = True
                else:
                    return      # browser closing / nobody scanned: browser_manager takes it from here


# ── BROWSER MANAGER (owns Playwright lifecycle + 12h internal recycle + remote close/open) ───
# Headless is the default. BROWSER_HEADLESS=false (in .env) opens a visible window, for diagnosing only.
HEADLESS = os.getenv("BROWSER_HEADLESS", "true").strip().lower() not in ("0", "false", "no", "off")
_IS_WINDOWS = os.name == "nt"


async def launch_browser_stack():
    """Launches a fresh Patchright + Chrome + context + page, stores refs.

    Anti-detection notes (measured on the real Chrome; do not "improve" these blindly):
      * Patchright already hides navigator.webdriver and the CDP leaks, so NO init scripts and no
        --disable-blink-features=AutomationControlled: faking plugins/languages/window.chrome made the browser LESS natural.
      * Headless Chrome announces itself as "HeadlessChrome" in the user agent. We read this Chrome's real UA and change only
        that word, so the version, OS and client hints stay consistent (a hard-coded UA from another version is a tell).
      * Headless reports a 800x600 screen: --screen-info + --window-size give a normal screen and a window whose outer size
        is larger than its inner size, like a real one. (--user-agent as a flag is NOT used: it blanks the client hints.)
      * No viewport emulation and no permission grants: nothing a real browser would not do.
    """
    playwright = await async_playwright().start()

    args: list[str] = []
    if not _IS_WINDOWS:                      # Linux VPS: often root and a small /dev/shm
        args += ["--no-sandbox", "--disable-dev-shm-usage"]
    if HEADLESS:
        args += ["--window-size=1366,850", "--screen-info={1920x1080}"]
    browser = await playwright.chromium.launch(headless=HEADLESS, channel="chrome", args=args)

    user_agent = None
    probe = await browser.new_context()
    try:
        native = await (await probe.new_page()).evaluate("navigator.userAgent")
    finally:
        await probe.close()
    if "HeadlessChrome" in native:
        user_agent = native.replace("HeadlessChrome", "Chrome")

    context = await browser.new_context(
        user_agent=user_agent,
        locale="en-NG",
        timezone_id="Africa/Lagos",
        no_viewport=True,
    )

    page = await context.new_page()

    browser_ref["playwright"] = playwright
    browser_ref["browser"]    = browser
    browser_ref["context"]    = context
    browser_ref["page"]       = page

    State.browser_opened = True
    Events.browser_launched.set()
    log(f"[+] Browser stack launched (patchright, {'headless' if HEADLESS else 'visible window'}).")
    return playwright, browser, context, page


async def close_browser_stack(pause_intent: bool = True):
    """Cancels the running session task and tears down the browser stack.

    pause_intent controls whether this teardown should also flip the user's
    'running' (pause/resume) intent to False. This should be True for a real
    user-driven close (or a login failure, where nothing was running anyway),
    but False for the transparent 12h internal recycle — that relaunch should
    come back up in whatever running-state the user last chose, not silently
    paused.
    """
    task = State.session_task
    if task and not task.done():
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
    State.session_task = None

    browser = browser_ref.get("browser")
    playwright = browser_ref.get("playwright")
    if browser:
        try:
            await browser.close()
        except Exception as e:
            log(f"[!] Error closing browser: {e}")
    if playwright:
        try:
            await playwright.stop()
        except Exception as e:
            log(f"[!] Error stopping playwright: {e}")

    browser_ref["playwright"] = None
    browser_ref["browser"]    = None
    browser_ref["context"]    = None
    browser_ref["page"]       = None

    State.browser_opened = False
    link.set_logged_in(False)
    Events.browser_launched.clear()
    if pause_intent:
        State.running = False

    log("[+] Browser stack closed.")
    save_persisted_intent()


async def browser_manager():
    """
    Owns the full Playwright/browser lifecycle.

    Waits on `browser_enabled` before doing anything. When enabled, launches
    the stack, logs in, starts the keepalive session task, then sleeps until
    either the 12h internal recycle mark is hit OR the user clears
    `browser_enabled` (remote "Close Browser") — whichever comes first. On
    recycle it relaunches immediately (preserving whatever running-state was
    already in effect); on a user-requested close it tears everything down,
    marks running=False, and goes back to waiting until "Open Browser" is
    tapped.
    """
    while True:
        await Events.browser_enabled.wait()

        # After a reboot or power cut the bot often starts before the network is up (also covers a recycle during an outage).
        if not await wait_for_network():
            continue                       # browser close requested while waiting

        playwright, browser, context, page = await launch_browser_stack()

        # State.browser_opened is already True — set inside launch_browser_stack().
        # Authentication is a separate concern that happens below.
        await notify("🌐 Checking session...")

        has_cookies = await load_cookies(context)
        if has_cookies:
            if not await safe_goto(page, BYBIT_P2P_URL):
                log("[i] Browser close requested while waiting for the network - tearing down.")
                await close_browser_stack(pause_intent=True)
                continue
            await asyncio.sleep(4)

        login_state = await check_login_resilient(page) if has_cookies else False
        if login_state is None:
            log("[i] Browser close requested while waiting for the network - tearing down.")
            await close_browser_stack(pause_intent=True)
            continue
        if not login_state:
            success = await qr_login(context)
            if not success:
                log("[i] Browser close requested during QR login — tearing down.")
                await close_browser_stack(pause_intent=True)
                continue

        if not Events.browser_enabled.is_set():
            # user closed the browser while login was waiting
            log("[i] Browser close requested during login — tearing down.")
            await close_browser_stack(pause_intent=True)
            continue

        final_state = await check_login_resilient(page)
        if final_state is None:
            log("[i] Browser close requested while waiting for the network - tearing down.")
            await close_browser_stack(pause_intent=True)
            continue
        if not final_state:
            log("[!] Could not log in. Exiting browser_manager.")
            await send_telegram_raw("❌ Keep-Alive failed to start. Could not log in.")
            await close_browser_stack(pause_intent=True)
            return

        link.set_logged_in(True)
        if State.running:
            log("[+] Logged in. Starting keep-alive (restored 'running' state)...")
            State.session_task = asyncio.create_task(
                run_safe("KeepAliveLoop", keepalive_loop, page, context)
            )
        else:
            log("[+] Logged in, but restored state was PAUSED — leaving session task off.")
            State.started_at = datetime.now()
            await notify("✅ Bybit browser is up (restored PAUSED state — tap ▶️ Resume to go ONLINE).")

        log(f"[i] Browser stack will recycle in {BROWSER_RECYCLE_SECONDS // 3600}h (or sooner if closed remotely).")

        # Sleep for the recycle window, but wake early + often to check
        # whether a remote "Close Browser" request came in.
        elapsed = 0
        while elapsed < BROWSER_RECYCLE_SECONDS and Events.browser_enabled.is_set():
            await asyncio.sleep(min(BROWSER_ENABLED_CHECK_INTERVAL, BROWSER_RECYCLE_SECONDS - elapsed))
            elapsed += BROWSER_ENABLED_CHECK_INTERVAL

        if Events.browser_enabled.is_set():
            # Transparent internal recycle — do NOT touch the user's pause
            # intent. Whatever 'running' was before (True or False) should
            # still be true right after relaunch.
            log("[~] 12h internal recycle — closing browser stack and relaunching...")
            await notify("🔄 Internal 12h browser recycle — closing and relaunching Chrome (Telegram bot unaffected).")
            await close_browser_stack(pause_intent=False)
        else:
            # browser_enabled was cleared — either by the handler (direct close)
            # or some other path. Only act if the browser is still open, meaning
            # the handler didn't already close and notify. Prevents the duplicate
            # "Browser CLOSED" message when the handler does the close directly.
            if State.browser_opened:
                log("[~] Remote close detected — closing browser stack and standing by.")
                await notify("🔴 Browser CLOSED.\nYou will appear OFFLINE. Tap 🟢 Open Browser to bring it back up.")
                await close_browser_stack(pause_intent=True)
            else:
                log("[~] Remote close detected — browser already closed by handler, skipping.")
        # loop restarts: either relaunches immediately (recycle) or blocks
        # on browser_enabled.wait() until the user taps "Open Browser".



# ── TELEGRAM HANDLERS ─────────────────────────────────────────────────────────
@router.message(lambda m: m.text in ("⏸ Pause", "▶️ Resume"))
async def cmd_toggle_pause(message: Message):
    if message.chat.id != CHAT_ID:
        return

    if not State.browser_opened:
        await message.answer(
            "⚠️ Browser is closed right now — nothing to pause/resume.\nTap 🟢 Open Browser first.",
            reply_markup=get_keyboard()
        )
        return

    task = State.session_task

    if task and not task.done():
        # currently running -> pause
        task.cancel()
        State.session_task = None
        State.running = False
        save_persisted_intent()
        log("[Telegram] Paused by user — session task cancelled.")
        await message.answer(
            "⏸ Keep-Alive PAUSED.\nYou will appear OFFLINE on P2P.",
            reply_markup=get_keyboard()
        )
    else:
        # currently paused -> resume
        page    = browser_ref.get("page")
        context = browser_ref.get("context")
        if page is None or context is None:
            await message.answer(
                "⚠️ Browser isn't ready yet — try again in a moment.",
                reply_markup=get_keyboard()
            )
            return
        State.running = True
        State.session_task = asyncio.create_task(
            run_safe("KeepAliveLoop", keepalive_loop, page, context)
        )
        save_persisted_intent()
        log("[Telegram] Resumed by user — session task created.")
        await message.answer(
            "▶️ Keep-Alive RESUMED.\nYou will appear ONLINE on next refresh cycle.",
            reply_markup=get_keyboard()
        )


@router.message(lambda m: m.text in ("🔴 Close Browser", "🟢 Open Browser"))
async def cmd_toggle_browser(message: Message):
    if message.chat.id != CHAT_ID:
        return

    if message.text == "🔴 Close Browser":
        if not State.browser_opened:
            await message.answer(
                "⚠️ Browser is already closed — nothing to do.\nTap 🟢 Open Browser to bring it back up.",
                reply_markup=get_keyboard()
            )
            return
        log("[Telegram] Close Browser requested by user.")
        Events.browser_enabled.clear()
        # Close directly — State.browser_opened and Events.browser_launched
        # are both cleared inside close_browser_stack(), so get_keyboard()
        # returns the flipped button confirmed in the reply below.
        await close_browser_stack(pause_intent=True)
        await message.answer(
            "🔴 Browser CLOSED.\nYou will appear OFFLINE on P2P. Tap 🟢 Open Browser to bring it back up.",
            reply_markup=get_keyboard()
        )

    elif message.text == "🟢 Open Browser":
        if State.browser_opened:
            await message.answer(
                "⚠️ Browser is already open — nothing to do.\nTap 🔴 Close Browser to shut it down.",
                reply_markup=get_keyboard()
            )
            return
        log("[Telegram] Open Browser requested by user.")
        # Clear first so we get a fresh signal from this launch.
        Events.browser_launched.clear()
        State.running = True
        Events.browser_enabled.set()
        save_persisted_intent()
        # Wait for launch_browser_stack() to confirm the browser is genuinely
        # up before replying — keyboard flips only when it's real.
        try:
            await asyncio.wait_for(Events.browser_launched.wait(), timeout=30)
            await message.answer(
                "🟢 Browser OPENED.\nKeep-Alive will resume automatically once the session is restored.",
                reply_markup=get_keyboard()
            )
        except asyncio.TimeoutError:
            log("[!] Browser launch timed out — no confirmation from launch_browser_stack.")
            await message.answer(
                "⚠️ Browser launch timed out. Check VPS and try again.",
                reply_markup=get_keyboard()
            )


@router.message(lambda m: m.text == "📊 Status")
async def cmd_status(message: Message):
    if message.chat.id != CHAT_ID:
        return

    task = State.session_task
    task_alive = bool(task and not task.done())
    browser_str = "🟢 Open" if State.browser_opened else "🔴 Closed"
    running_str = "▶️ Running" if task_alive else "⏸ Paused"
    session_str = "✅ Alive"   if State.session_alive else "🔴 DEAD"
    last_str    = (
        State.last_refresh.strftime("%Y-%m-%d %H:%M:%S")
        if State.last_refresh else "Not yet"
    )
    uptime_str  = (
        str(datetime.now() - State.started_at).split(".")[0]
        if State.started_at else "N/A"
    )

    await message.answer(
        f"📊 Keep-Alive Status\n\n"
        f"Browser:         {browser_str}\n"
        f"State:           {running_str}\n"
        f"Session:         {session_str}\n"
        f"Last refresh:    {last_str}\n"
        f"Total refreshes: {State.refresh_count}\n"
        f"Uptime:          {uptime_str}",
        reply_markup=get_keyboard()
    )


# ── MAIN ──────────────────────────────────────────────────────────────────────
async def start_telegram():

    marker = HOST.restart_marker

    if marker is not None and marker.exists():
        marker.unlink()
        log("[i] Detected scheduled restart marker — quiet restart, no call.")
        await notify("🔄 Bybit Keep-Alive scheduled restart completed.")
    else:
        log("[i] Genuine startup (no scheduled-restart marker) — sending call.")
        await notify(f"🚀 Bybit Keep-Alive process starting up on {HOST.label}...")
        if HOST.startup_call:
            await alert_client.trigger_call(
                source="bybit-keepalive",
                error_signature="process_startup",
                message=f"Bybit Keep-Alive process just started on the {HOST.label}. Updated now {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
            )

    log("[*] Telegram bot started.")
    await dp.start_polling(bot)


async def init_session_store() -> bool:
    """Validate config and load the encrypted session from MongoDB into memory.
    Returns False only for fatal misconfiguration; runtime DB/crypto problems fall
    back to QR login (and the next successful login re-saves a fresh session)."""
    try:
        store.configure()
    except SessionStoreConfigError as e:
        log(f"[!] Session storage misconfigured: {e}")
        await send_telegram_raw(f"❌ Keep-Alive cannot start: {e}")
        return False

    status = await store.load()
    for _ in range(3):
        if status != "db_error":
            break
        # Typical right after a reboot or power cut: the network is not up yet. Wait for it and ask again before giving
        # up on the saved session (falling back to QR would ask you to scan although a valid session is stored).
        log("[net] Could not reach MongoDB at startup - waiting for the network and retrying...")
        await wait_for_network(watch_browser=False)
        await asyncio.sleep(5)
        status = await store.load()
    if status == "loaded":
        log(f"[+] Session loaded from MongoDB into memory ({len(store.cookies)} cookies).")
    elif status == "empty":
        log("[i] No session in MongoDB yet — QR login will run.")
    elif status == "unreadable":
        log(f"[!] Stored session could not be decrypted ({store.last_error}) — wrong SESSION_ENC_KEY? QR login will run.")
        await send_telegram_raw("⚠️ Stored Bybit session could not be decrypted (wrong SESSION_ENC_KEY?). Falling back to QR login.")
    else:  # db_error
        log(f"[!] MongoDB unreachable at startup ({store.last_error}) — QR login will run; saves will retry on next login.")
        await send_telegram_raw(f"⚠️ MongoDB unreachable at startup:\n{store.last_error}\nFalling back to QR login.")
    return True


async def shutdown_for_restart():
    """Tidy stop used by the auto-updater right before it relaunches the process."""
    log("[~] Auto-update: shutting down for restart...")
    try:
        await dp.stop_polling()
    except Exception:
        pass
    await close_browser_stack(pause_intent=False)   # keep the user's pause/resume intent for the next run
    await link.close()
    await alert_client.close()
    await store.close()
    try:
        await bot.session.close()
    except Exception:
        pass


async def browser_manager_guarded():
    """browser_manager, but a crash first closes the half-open Chrome/Playwright so run_safe's restart never orphans one."""
    try:
        await browser_manager()
    except asyncio.CancelledError:
        raise
    except Exception:
        if browser_ref.get("browser") or browser_ref.get("playwright"):
            log("[!] BrowserManager crashed - closing the half-open browser before it restarts.")
            try:
                await close_browser_stack(pause_intent=False)    # keep the user's pause/resume intent
            except Exception as e:
                log(f"[!] Cleanup after BrowserManager crash failed: {e}")
        raise


async def main(host: HostProfile | None = None):
    global HOST
    if host is not None:
        HOST = host
    log("=" * 55)
    log("  Bybit P2P Keep-Alive")
    log(f"  Host: {HOST.label}")
    log("=" * 55)

    apply_persisted_intent()

    if not await init_session_store():
        return

    tasks = [
        run_safe("TelegramBot", start_telegram),
        run_safe("BrowserManager", browser_manager_guarded),
    ]
    if link.enabled:
        tasks.append(run_safe("AggregatorLink", link.run))
    if HOST.auto_update:
        from auto_update import AutoUpdater
        updater = AutoUpdater(shutdown_hook=shutdown_for_restart, failed=lambda: State.task_failed)
        tasks.append(run_safe("AutoUpdater", updater.run))

    try:
        await asyncio.gather(*tasks)
    finally:
        log("[+] Shutting down. Closing browser...")
        await link.close()
        await close_browser_stack(pause_intent=True)
        await alert_client.close()
        await store.close()


if __name__ == "__main__":
    raise SystemExit("Run run_vps.py (VPS) or run_local.py (Windows) instead of bot.py.")
