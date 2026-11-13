"""Outbound WebSocket link to the Aggregator (Render). Enabled by setting LINK_URL.

This machine is the only place that logs in to Bybit. The Aggregator sends every Bybit web request down this socket;
we run it from this IP with the live browser session's cookies swapped in, and send status, headers (duplicate
Set-Cookie kept) and body straight back. Nothing on this machine listens on a port: we only connect out.

Env:
  LINK_URL      the Aggregator's BASE url incl. its mount, e.g. https://<host>/p2p_aggregator (empty = link disabled).
                The Aggregator prints the exact value at startup ("Keep-Alive LINK_URL=..."). https->wss and the
                /keepalive-link suffix are added here; a full wss://.../keepalive-link url also works unchanged.
  LINK_KEY      shared secret = BYBIT_WEB_RELAY_KEY on the Aggregator
  LINK_COOKIES  optional, comma-separated cookie names injected into each request ("*" = every bybit.com cookie).
                Default: secure-token,isLogin,_abck,_rdt_uuid,bm_sv,im_token

Rules enforced here, whatever the Aggregator sends: https://www.bybit.com only (port 443, no userinfo), GET/POST,
no redirects, body <= 1 MB, the Cookie header from the Aggregator is dropped, headers and bodies are never logged.
Liveness: ping every 20 s, no frame for 50 s = reconnect. Reconnects forever with backoff (1 s -> 30 s).

Frames: see the Aggregator's app/keepalive_link.py (Bybit_P2P_Order_Aggregator repo). Change both sides together.

Ops notes (read this before touching or deploying):
  * Enabled only when LINK_URL is set. Remove it to turn the link off. Set it on ONE machine only: a second instance
    replaces the first (close code 4000) and the replaced one waits REPLACED_WAIT (60 s) instead of fighting.
  * Login state is pushed by bot.py via link.set_logged_in() (QR login, refresh, cookie reload, browser close/recycle).
    If the browser has no secure-token, _cookie_header() reports logged out AND fires on_rejected so bot.py re-checks now.
  * The Aggregator's Cookie header is always dropped; the live browser cookies in LINK_COOKIES are used. If Bybit
    challenges requests, try LINK_COOKIES=* . _by_l_g_d (review `guid` header) is NOT in the default list on purpose:
    the old saved session never had it. If reviews fail, add a guid header from that cookie for the review path only.
  * Tested with an ad-hoc integration script (real uvicorn server + this client over a socket), not a file in the repo.
"""
from __future__ import annotations

import asyncio
import base64
import binascii
import json
import os
import random
from typing import Awaitable, Callable, Optional
from urllib.parse import urlsplit, urlunsplit

import aiohttp

PING_EVERY = 20.0
IDLE_LIMIT = 50.0
BACKOFF_MIN = 1.0
BACKOFF_MAX = 30.0
REPLACED_WAIT = 60.0   # another Keep-Alive instance took over the link: stay quiet this long instead of fighting for it
CONNECT_TIMEOUT = 20.0
ALLOWED_HOSTS = {"www.bybit.com"}
ALLOWED_METHODS = {"GET", "POST"}
MAX_BODY_BYTES = 1_000_000
MAX_REQUEST_SECS = 60.0
DEFAULT_COOKIES = "secure-token,isLogin,_abck,_rdt_uuid,bm_sv,im_token"

_DROP_REQUEST_HEADERS = {"host", "content-length", "connection", "transfer-encoding", "keep-alive", "upgrade", "cookie"}
_DROP_RESPONSE_HEADERS = {"content-encoding", "content-length", "transfer-encoding", "connection", "keep-alive"}


LINK_SUFFIX = "/keepalive-link"   # must match LINK_PATH in the Aggregator's config.py


def _link_url(raw: str) -> str:
    """Base url (http/https/ws/wss, with the Aggregator's mount path) -> the WebSocket url; the suffix is added once."""
    raw = (raw or "").strip()
    if not raw:
        return ""
    p = urlsplit(raw)
    scheme = {"https": "wss", "http": "ws"}.get(p.scheme, p.scheme)
    path = p.path.rstrip("/")
    if not path.endswith(LINK_SUFFIX):
        path += LINK_SUFFIX
    return urlunsplit((scheme, p.netloc, path, p.query, ""))


class _Refused(Exception):
    pass


class _LoggedOut(Exception):
    pass


class LinkClient:
    def __init__(self) -> None:
        self.url = _link_url(os.getenv("LINK_URL", ""))
        self.key = os.getenv("LINK_KEY", "").strip()
        raw = os.getenv("LINK_COOKIES", DEFAULT_COOKIES).strip()
        self._all_cookies = raw == "*"
        self._cookie_names = {n.strip() for n in raw.split(",") if n.strip()}
        self.logged_in = False
        self.get_context: Callable[[], object] = lambda: None                 # live Playwright context or None
        self.log: Callable[[str], None] = print
        self.on_rejected: Optional[Callable[[], Awaitable[None]]] = None      # Aggregator: Bybit refused the session
        self._ws: Optional[aiohttp.ClientWebSocketResponse] = None
        self._http: Optional[aiohttp.ClientSession] = None
        self._send_lock = asyncio.Lock()
        self._tasks: set[asyncio.Task] = set()

    @property
    def enabled(self) -> bool:
        return bool(self.url)

    def configure(self, *, get_context, log, on_rejected=None) -> None:
        self.get_context, self.log, self.on_rejected = get_context, log, on_rejected

    # ── status ───────────────────────────────────────────────────────────
    def set_logged_in(self, value: bool) -> None:
        """Called by the bot whenever its Bybit login state changes; pushed to the Aggregator at once."""
        value = bool(value)
        if value == self.logged_in:
            return
        self.logged_in = value
        self.log(f"[link] Bybit session: {'logged in' if value else 'logged out'}")
        if self._ws is not None:
            self._spawn(self._send({"t": "status", "logged_in": value}))

    def _spawn(self, coro) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _send(self, frame: dict) -> bool:
        ws = self._ws
        if ws is None or ws.closed:
            return False
        try:
            async with self._send_lock:
                await ws.send_str(json.dumps(frame))
            return True
        except Exception as exc:  # noqa: BLE001
            self.log(f"[link] send failed: {type(exc).__name__}")
            return False

    # ── connection loop ──────────────────────────────────────────────────
    async def run(self) -> None:
        if not self.key:
            self.log("[link] LINK_URL is set but LINK_KEY is missing - link disabled.")
            return
        if not self.url.startswith("wss://") and urlsplit(self.url).hostname not in ("localhost", "127.0.0.1"):
            self.log("[link] WARNING: LINK_URL is not wss:// - the key and session travel unencrypted.")
        self._http = aiohttp.ClientSession(cookie_jar=aiohttp.DummyCookieJar())
        backoff = BACKOFF_MIN
        while True:
            started = asyncio.get_running_loop().time()
            code = None
            try:
                code = await self._connection()
            except asyncio.CancelledError:
                raise
            except aiohttp.WSServerHandshakeError as exc:
                self.log(f"[link] Aggregator refused the connection (HTTP {exc.status}) - wrong LINK_KEY/URL, or not deployed yet.")
            except Exception as exc:  # noqa: BLE001 - never stop reconnecting
                self.log(f"[link] connection failed: {type(exc).__name__}: {exc}")
            finally:
                self._ws = None
            if code == 4000:
                self.log(f"[link] another Keep-Alive instance took over the link - waiting {REPLACED_WAIT:.0f}s")
                await asyncio.sleep(REPLACED_WAIT)
                backoff = BACKOFF_MIN
                continue
            if asyncio.get_running_loop().time() - started > 30:   # it was up for a while: start from a short wait
                backoff = BACKOFF_MIN
            wait = backoff * random.uniform(0.8, 1.2)
            self.log(f"[link] reconnecting in {wait:.1f}s")
            await asyncio.sleep(wait)
            backoff = min(backoff * 2, BACKOFF_MAX)

    async def _connection(self) -> Optional[int]:
        ws = await asyncio.wait_for(
            self._http.ws_connect(self.url, headers={"X-Relay-Key": self.key}, max_msg_size=8 * 1024 * 1024),
            CONNECT_TIMEOUT)
        self._ws = ws
        self.log("[link] connected to the Aggregator")
        await self._send({"t": "hello", "logged_in": self.logged_in})
        pinger = asyncio.create_task(self._pinger(ws))
        try:
            while True:
                msg = await ws.receive(timeout=IDLE_LIMIT)
                if msg.type == aiohttp.WSMsgType.TEXT:
                    self._on_frame(msg.data)
                elif msg.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSING,
                                  aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                    self.log(f"[link] closed by the Aggregator (code {ws.close_code})")
                    return msg.data if msg.type == aiohttp.WSMsgType.CLOSE else None
        except asyncio.TimeoutError:
            self.log(f"[link] no frame for {IDLE_LIMIT:.0f}s - dropping the link")
        finally:
            pinger.cancel()
            try:
                await asyncio.wait_for(ws.close(), 5)
            except Exception:  # noqa: BLE001
                pass

    async def _pinger(self, ws) -> None:
        while not ws.closed:
            await asyncio.sleep(PING_EVERY)
            if not await self._send({"t": "ping"}):
                await ws.close()
                return

    def _on_frame(self, raw: str) -> None:
        try:
            msg = json.loads(raw)
        except ValueError:
            return
        if not isinstance(msg, dict):
            return
        kind = msg.get("t")
        if kind == "req":
            self._spawn(self._handle(msg))
        elif kind == "rejected" and self.on_rejected is not None:
            self.logged_in = False
            self._spawn(self._safe(self.on_rejected))

    async def _safe(self, fn) -> None:
        try:
            await fn()
        except Exception as exc:  # noqa: BLE001
            self.log(f"[link] callback failed: {exc!r}")

    # ── executing one Aggregator request ─────────────────────────────────
    async def _handle(self, req: dict) -> None:
        rid = req.get("id")
        try:
            result = await self._execute(req)
        except _LoggedOut:
            result = {"error": "logged_out"}
        except _Refused as exc:
            result = {"error": f"refused: {exc}"}
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            result = {"error": f"upstream {type(exc).__name__}"}
        except Exception as exc:  # noqa: BLE001
            self.log(f"[link] request failed: {type(exc).__name__}")
            result = {"error": "internal error"}
        await self._send({"t": "res", "id": rid, **result})

    async def _cookie_header(self) -> str:
        ctx = self.get_context()
        if ctx is None:
            self.set_logged_in(False)
            raise _LoggedOut()
        if not self.logged_in:
            raise _LoggedOut()
        jar: dict[str, str] = {}
        for c in await ctx.cookies("https://www.bybit.com"):
            if self._all_cookies or c["name"] in self._cookie_names:
                jar[c["name"]] = c["value"]
        if not jar.get("secure-token"):   # the browser lost its session: tell the Aggregator and have the bot re-check now
            self.set_logged_in(False)
            if self.on_rejected is not None:
                self._spawn(self._safe(self.on_rejected))
            raise _LoggedOut()
        return "; ".join(f"{n}={v}" for n, v in jar.items())

    async def _execute(self, req: dict) -> dict:
        method = str(req.get("method", "")).upper()
        if method not in ALLOWED_METHODS:
            raise _Refused("method")
        url = str(req.get("url", ""))
        parts = urlsplit(url)
        if (parts.scheme != "https" or parts.username or parts.password or parts.port not in (None, 443)
                or (parts.hostname or "").lower() not in ALLOWED_HOSTS):
            raise _Refused("url")
        try:
            body = base64.b64decode(req["body_b64"], validate=True) if req.get("body_b64") else None
        except (binascii.Error, ValueError):
            raise _Refused("body") from None
        if body is not None and len(body) > MAX_BODY_BYTES:
            raise _Refused("body too large")
        sent = req.get("headers") or {}
        headers = {str(k): str(v) for k, v in sent.items() if str(k).lower() not in _DROP_REQUEST_HEADERS}
        headers["Cookie"] = await self._cookie_header()
        try:
            timeout = min(max(float(req.get("timeout", 15.0)), 1.0), MAX_REQUEST_SECS)
        except (TypeError, ValueError):
            timeout = 15.0
        async with self._http.request(method, url, headers=headers, data=body, allow_redirects=False,
                                      timeout=aiohttp.ClientTimeout(total=timeout)) as resp:
            raw = await resp.read()
            return {
                "status": resp.status,
                "headers": [[k, v] for k, v in resp.headers.items() if k.lower() not in _DROP_RESPONSE_HEADERS],
                "body_b64": base64.b64encode(raw).decode("ascii"),
            }

    async def close(self) -> None:
        if self._ws is not None and not self._ws.closed:
            try:
                await self._ws.close()
            except Exception:  # noqa: BLE001
                pass
        if self._http is not None and not self._http.closed:
            await self._http.close()


link = LinkClient()
