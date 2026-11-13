"""
Encrypted Bybit session storage (MongoDB).

- The live session (Playwright cookie list) lives in memory: `store.cookies`.
- MongoDB holds ONE document containing the same cookies, Fernet-encrypted.
  Nothing readable is ever stored in the database or on disk.
- save()  -> memory first, then database (a DB outage never loses the live session).
- load()  -> database -> decrypt -> memory (called once at startup).

Environment variables
    MONGO_URI         MongoDB connection string                       (required)
    SESSION_ENC_KEY   Fernet key (generate: python session_store.py genkey) (required)
    MONGO_DB_NAME     database name                  (optional, default: bybit_keepalive)
    MONGO_COLLECTION  collection name                (optional, default: sessions)

CLI helpers
    python session_store.py genkey                 print a fresh encryption key
    python session_store.py import [file.json]     one-time import of the old
                                                   bybit_session.json into the database
"""

import asyncio
import base64
import json
import os
import sys
from datetime import datetime, timezone

from cryptography.fernet import Fernet, InvalidToken, MultiFernet
from dotenv import load_dotenv

load_dotenv()

DOC_ID = "bybit_session"


def _token_expiry(cookies: list[dict]) -> float | None:
    """Expiry (epoch) of the secure-token JWT, stored in clear for diagnostics; None if unknown."""
    try:
        token = next(c["value"] for c in cookies if c.get("name") == "secure-token")
        payload = token.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        return float(json.loads(base64.urlsafe_b64decode(payload))["exp"])
    except Exception:
        return None
SCHEMA_VERSION = 1


class SessionStoreConfigError(RuntimeError):
    """Missing / invalid configuration — fatal, tells the user exactly what to fix."""


class SessionStore:
    def __init__(self):
        self.cookies: list[dict] | None = None   # the live session (memory copy)
        self._client = None
        self._collection = None
        self._fernet: MultiFernet | None = None
        self._lock = asyncio.Lock()               # serialises DB writes

    # ── setup ────────────────────────────────────────────────────────────────
    def configure(self):
        """Validate env + build the Mongo client and cipher. Raises SessionStoreConfigError."""
        uri = os.getenv("MONGO_URI", "").strip()
        key = os.getenv("SESSION_ENC_KEY", "").strip()
        if not uri:
            raise SessionStoreConfigError("MONGO_URI is not set in the environment.")
        if not key:
            raise SessionStoreConfigError(
                "SESSION_ENC_KEY is not set. Generate one with: python session_store.py genkey"
            )
        try:
            self._fernet = MultiFernet([Fernet(k.strip().encode()) for k in key.split(",") if k.strip()])   # first key encrypts, all decrypt (comma-separated = key rotation)
        except Exception as e:
            raise SessionStoreConfigError(
                f"SESSION_ENC_KEY is not a valid Fernet key ({e}). "
                "Generate one with: python session_store.py genkey"
            )

        from motor.motor_asyncio import AsyncIOMotorClient   # imported lazily (CLI genkey needs no motor)

        self._client = AsyncIOMotorClient(uri, serverSelectionTimeoutMS=10_000)
        db = self._client[os.getenv("MONGO_DB_NAME", "bybit_keepalive")]
        self._collection = db[os.getenv("MONGO_COLLECTION", "sessions")]

    async def close(self):
        if self._client is not None:
            self._client.close()
            self._client = None

    # ── crypto ───────────────────────────────────────────────────────────────
    def _encrypt(self, cookies: list[dict]) -> str:
        raw = json.dumps(cookies, separators=(",", ":")).encode()
        return self._fernet.encrypt(raw).decode()

    def _decrypt(self, token: str) -> list[dict]:
        return json.loads(self._fernet.decrypt(token.encode()).decode())

    # ── load / save ──────────────────────────────────────────────────────────
    async def load(self, retries: int = 3) -> str:
        """
        Load the session from the database into memory.
        Returns one of: "loaded", "empty", "unreadable", "db_error".
        Never raises for runtime problems — the bot falls back to QR login.
        """
        last_err = None
        for attempt in range(1, retries + 1):
            try:
                doc = await self._collection.find_one({"_id": DOC_ID})
                break
            except Exception as e:
                last_err = e
                await asyncio.sleep(2 * attempt)
        else:
            self._last_error = f"{type(last_err).__name__}: {last_err}"
            return "db_error"

        if not doc or not doc.get("data"):
            return "empty"
        try:
            cookies = self._decrypt(doc["data"])
            if not isinstance(cookies, list):
                raise ValueError("decrypted payload is not a cookie list")
        except (InvalidToken, ValueError, json.JSONDecodeError) as e:
            self._last_error = f"{type(e).__name__}: {e}"
            return "unreadable"
        self.cookies = cookies
        return "loaded"

    async def save(self, cookies: list[dict]) -> tuple[bool, str | None]:
        """
        Update memory FIRST, then the database.
        Returns (db_ok, error_text). Memory is updated even if the DB write fails.
        """
        self.cookies = cookies
        async with self._lock:
            try:
                await self._collection.update_one(
                    {"_id": DOC_ID},
                    {"$set": {
                        "data": self._encrypt(cookies),
                        "v": SCHEMA_VERSION,
                        "expires_at": _token_expiry(cookies),
                        "updated_at": datetime.now(timezone.utc),
                    }},
                    upsert=True,
                )
                return True, None
            except Exception as e:
                return False, f"{type(e).__name__}: {e}"

    _last_error: str | None = None

    @property
    def last_error(self) -> str | None:
        return self._last_error


# ── CLI ───────────────────────────────────────────────────────────────────────
async def _cli_import(path: str):
    with open(path, "r", encoding="utf-8") as f:
        cookies = json.load(f)
    if not isinstance(cookies, list) or not cookies:
        sys.exit(f"{path} does not contain a cookie list.")
    store = SessionStore()
    store.configure()
    ok, err = await store.save(cookies)
    await store.close()
    if not ok:
        sys.exit(f"Import failed: {err}")
    print(f"Imported {len(cookies)} cookies from {path} into MongoDB (encrypted).")
    print("You can now delete the plaintext file once you've confirmed the bot starts.")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "genkey":
        print(Fernet.generate_key().decode())
    elif cmd == "import":
        asyncio.run(_cli_import(sys.argv[2] if len(sys.argv) > 2 else "bybit_session.json"))
    else:
        print(__doc__)
