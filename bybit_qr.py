"""
Bybit QR-login transport (no Telegram, no Playwright in here).

Ported from the Bybit_P2P_Order_Aggregator, where it is confirmed working:
  * status endpoint is POST /x-api/user/public/qrcode/status {"uuid": ...}
    (the old GET /x-api/v3/public/qrcode/status?uuid= now answers 404)
  * status codes: "202" scanned, "200" confirmed, "401" this QR is dead
  * cookies Bybit sets during the login (Set-Cookie of generate + every status poll) are collected
    in a jar and sent back on the next request, exactly like a browser would
  * the session is built from secure-token + the bot-protection cookies Bybit hands out

Used by bot.py: qr_login().
"""

from __future__ import annotations

import json
import time
from email.utils import parsedate_to_datetime
from typing import Optional

import aiohttp

QR_GENERATE_URL = "https://www.bybit.com/x-api/v3/public/qrcode/generate"
QR_STATUS_URL   = "https://www.bybit.com/x-api/user/public/qrcode/status"   # POST {"uuid": ...}
QR_POLL_MIN     = 5
QR_POLL_MAX     = 10
QR_EXPIRED_CODES = ("401",)      # seen in logs: 202 (scanned) -> 401 (dead)

# Cookies kept if Bybit sets them during the login (secure-token and isLogin are always built)
EXTRA_COOKIES = ("_abck", "_rdt_uuid", "bm_sv", "im_token")

QR_HEADERS = {
    "accept": "application/json",
    "accept-language": "en-US,en;q=0.9,en-NG;q=0.8",
    "content-type": "application/json;charset=UTF-8",
    "dnt": "1",
    "guid": "adf175f4-dd04-cd06-c0bf-b96824d7e3a7",
    "lang": "en",
    "platform": "pc",
    "referer": "https://www.bybit.com/en/login?redirect_url=https%3A%2F%2Fwww.bybit.com%2Fen%2F&isHomepage=1",
    "sec-fetch-dest": "empty",
    "sec-fetch-mode": "cors",
    "sec-fetch-site": "same-origin",
    "user-agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/153.0.0.0 Safari/537.36 Edg/153.0.0.0"
    ),
}


class QRError(Exception):
    """Bybit answered something unusable (bad ret_code, non-JSON, no token)."""


def parse_set_cookie(header: str) -> Optional[tuple[str, dict]]:
    """One Set-Cookie header -> (name, {value, expires (epoch or None), http_only}).
    Lenient on purpose: Bybit's bot-protection cookies contain characters stricter parsers reject."""
    parts = [p.strip() for p in header.split(";")]
    name, sep, value = parts[0].partition("=")
    name = name.strip()
    if not sep or not name:
        return None
    attrs: dict[str, str] = {}
    for part in parts[1:]:
        key, _, val = part.partition("=")
        attrs[key.strip().lower()] = val.strip()
    expires: Optional[float] = None
    if attrs.get("max-age"):
        try:
            expires = time.time() + int(attrs["max-age"])
        except ValueError:
            pass
    if expires is None and attrs.get("expires"):
        try:
            expires = parsedate_to_datetime(attrs["expires"]).timestamp()
        except (TypeError, ValueError):
            pass
    return name, {"value": value.strip(), "expires": expires, "http_only": "httponly" in attrs}


class QRLogin:
    """One login run: owns the HTTP session and the cookie jar shared by all QR codes of the run."""

    def __init__(self):
        self.jar: dict[str, dict] = {}
        self._http: aiohttp.ClientSession | None = None

    async def open(self):
        # DummyCookieJar: we manage cookies ourselves so the Cookie header is exactly what we intend
        self._http = aiohttp.ClientSession(cookie_jar=aiohttp.DummyCookieJar())

    async def close(self):
        if self._http is not None and not self._http.closed:
            await self._http.close()

    def _headers(self) -> dict:
        if not self.jar:
            return dict(QR_HEADERS)
        return {**QR_HEADERS, "cookie": "; ".join(f"{n}={i['value']}" for n, i in self.jar.items())}

    def _absorb(self, resp: aiohttp.ClientResponse):
        for header in resp.headers.getall("Set-Cookie", []):
            parsed = parse_set_cookie(header)
            if parsed:
                self.jar[parsed[0]] = parsed[1]

    async def generate(self) -> tuple[str, str]:
        """New QR -> (uuid, codeContent)."""
        async with self._http.get(QR_GENERATE_URL, headers=self._headers(), allow_redirects=False,
                                  timeout=aiohttp.ClientTimeout(total=15)) as resp:
            self._absorb(resp)
            try:
                data = await resp.json(content_type=None)
            except ValueError:
                raise QRError(f"QR generate: non-JSON reply (HTTP {resp.status})") from None
        if data.get("ret_code") != 0:
            raise QRError(f"QR generate failed: {data}")
        result = data["result"]
        return result["uuid"], result["codeContent"]

    async def status(self, uuid: str) -> tuple[Optional[str], dict, Optional[str]]:
        """Poll one QR -> (code as str or None, result dict, 'Token' response header)."""
        body = json.dumps({"uuid": uuid}).encode()
        async with self._http.post(QR_STATUS_URL, data=body, headers=self._headers(), allow_redirects=False,
                                   timeout=aiohttp.ClientTimeout(total=15)) as resp:
            self._absorb(resp)
            token_header = resp.headers.get("Token")
            raw = await resp.read()
            try:
                data = json.loads(raw.decode("utf-8"))
            except ValueError:
                raise QRError(f"QR status: non-JSON reply (HTTP {resp.status}, "
                              f"type {resp.headers.get('content-type')}, body {raw[:200]!r})") from None
        result = data.get("result") or {}
        code = result.get("code")
        return (str(code) if code is not None else None), result, token_header

    def build_cookies(self, result: dict, token_header: Optional[str]) -> list[dict]:
        """Playwright cookie list for a confirmed scan: isLogin, secure-token, (token), bot-protection extras."""
        secure = (self.jar.get("secure-token") or {}).get("value") or token_header or result.get("userToken", "")
        if not secure:
            raise QRError("QR confirmed but no secure-token in the response")

        def cookie(name: str, value: str, info: Optional[dict] = None) -> dict:
            c = {"name": name, "value": value, "domain": ".bybit.com", "path": "/", "secure": True}
            if info:
                if info.get("expires"):
                    c["expires"] = info["expires"]
                if info.get("http_only"):
                    c["httpOnly"] = True
            return c

        out = [cookie("isLogin", "1"), cookie("secure-token", secure, self.jar.get("secure-token"))]
        if result.get("userToken"):
            out.append(cookie("token", result["userToken"]))
        out += [cookie(n, self.jar[n]["value"], self.jar[n]) for n in EXTRA_COOKIES if n in self.jar]
        return out
