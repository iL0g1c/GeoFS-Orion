import time
import logging
from urllib.parse import unquote_plus

import requests

from .http_client import safe_post

UPDATE_URL = "https://mps.geo-fs.com/update"


class MultiplayerAPI:
    def __init__(self, sessionID, accountID):
        self.sessionID = sessionID
        self.accountID = accountID
        self.myID = None
        self.lastMsgID = 0
        self.log = logging.getLogger("eventhorizon.multiplayer")
        self.headers = {
            "Origin": "https://www.geo-fs.com",
            "Referer": "https://www.geo-fs.com/geofs.php",
            "User-Agent": "Mozilla/5.0",
        }
        # Dedicated keep-alive session for chat polling. The shared one in
        # http_client sends "Connection: close", which forces a fresh TCP + TLS
        # handshake on every poll (2x a second).
        self._poll_session = requests.Session()
        self._poll_session.headers.update(self.headers)
        self._poll_session.cookies.set("PHPSESSID", self.sessionID)

    def close(self):
        self._poll_session.close()

    def _body(self, msg_id, ci):
        return {
            "origin": "https://www.geo-fs.com",
            "acid": self.accountID,
            "sid": self.sessionID,
            "id": msg_id,
            "ac": 1,
            "co": [0.0] * 6,
            "ve": [0.0] * 6,
            "st": {"gr": 1, "as": 0},
            "ro": {"ad": 0},
            "ti": int(time.time() * 1000),
            "m": "",
            "ci": ci,
        }

    def handshake(self):
        """Initialize connection; populate self.myID and self.lastMsgID."""
        self.log.info("[mp] handshake: begin")
        while True:
            t0 = time.time()
            body = self._body("", 0)
            resp = safe_post(UPDATE_URL, body, timeout=(5, 15), max_json_retries=2,
                             cookies={"PHPSESSID": self.sessionID}, headers=self.headers)
            if not resp:
                self.log.warning("[mp] handshake step 1 failed; retrying in 5s")
                time.sleep(5)
                continue

            body = self._body(resp.get("myId"), 0)
            resp2 = safe_post(UPDATE_URL, body, timeout=(5, 15), max_json_retries=2,
                              cookies={"PHPSESSID": self.sessionID}, headers=self.headers)
            if not resp2:
                self.log.warning("[mp] handshake step 2 failed; retrying in 5s")
                time.sleep(5)
                continue

            self.myID = resp2.get("myId")
            self.lastMsgID = resp2.get("lastMsgId") or 0
            self.log.info("[mp] handshake ok myId=%s lastMsgId=%s in %.2fs",
                          self.myID, self.lastMsgID, time.time() - t0)
            return

    def poll_once(self, timeout=(3, 5)) -> list[dict]:
        """One chat request, no internal retries (the caller owns retry/backoff).

        Raises on any network/HTTP/JSON error so the poll loop can back off.
        """
        r = self._poll_session.post(UPDATE_URL, json=self._body(self.myID, self.lastMsgID), timeout=timeout)
        r.raise_for_status()
        resp = r.json()

        self.myID = resp.get("myId") or self.myID
        self.lastMsgID = resp.get("lastMsgId") or self.lastMsgID

        msgs = resp.get("chatMessages") or []
        server_time = resp["serverTime"] / 1000
        for m in msgs:
            m["serverTime"] = server_time
            if m.get("msg"):
                m["msg"] = unquote_plus(m["msg"])
        return msgs

    # kept for anything else that still calls it
    def getMessages(self, max_duration: float = 20.0) -> list[dict]:
        start = time.time()
        while True:
            try:
                return self.poll_once()
            except Exception as e:
                if time.time() - start >= max_duration:
                    raise TimeoutError(f"getMessages: soft deadline exceeded ({e})")
                time.sleep(2)