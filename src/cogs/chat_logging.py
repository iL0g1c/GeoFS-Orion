import asyncio
import time
from datetime import datetime, timezone

import discord
from discord import AllowedMentions
from discord.ext import commands

from tools.multiplayer_api import MultiplayerAPI
from cogs.config import Config

# ANSI colours for the Discord ```ansi block
GRAY, CYAN, YELLOW, RESET = "\u001b[0;37m", "\u001b[0;36m", "\u001b[0;33m", "\u001b[0m"

DISCORD_LIMIT = 2000
BLOCK_OPEN, BLOCK_CLOSE = "```ansi\n", "```"
MAX_BODY = DISCORD_LIMIT - len(BLOCK_OPEN) - len(BLOCK_CLOSE)

POLL_INTERVAL = 0.5        # target seconds between polls when chat is active
IDLE_INTERVAL = 2.0        # back off to this when chat is quiet
MAX_BACKOFF = 30.0         # cap on error backoff
STALL_SECONDS = 600        # re-handshake if lastMsgID hasn't moved for this long
SEND_GAP = 1.0             # min seconds between Discord sends (batches bursts)


def _clean(text: str) -> str:
    # stop user text from closing the code block early
    return (text or "").replace("```", "`​``")


class ChatLogging(commands.Cog):
    def __init__(self, bot, SessionID, AccountID, MongoDBDatabase, Logger):
        self.bot = bot
        self.logger = Logger
        self.multiplayerAPI = MultiplayerAPI(SessionID, AccountID)
        self.config = Config(self.bot)
        self.collection = MongoDBDatabase["chat_messages"]

        self._queue: asyncio.Queue[str] = asyncio.Queue()
        self._tasks: list[asyncio.Task] = []
        self._channel = None

        # stats for the heartbeat
        self._failures = 0
        self._last_success_ts = 0.0
        self._last_msgid = None
        self._last_msgid_change_ts = time.time()

    # ---------------------------------------------------------------- lifecycle
    async def cog_load(self):
        cfg = self.config.load_config()          # read once, not every tick
        if not cfg["displayChat"]:
            return
        self._channel_id = cfg["chatLogChannel"]
        self._tasks = [
            asyncio.create_task(self._poll_loop(), name="chat-poll"),
            asyncio.create_task(self._send_loop(), name="chat-send"),
            asyncio.create_task(self._heartbeat_loop(), name="chat-hb"),
        ]

    async def cog_unload(self):
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self.multiplayerAPI.close()

    async def _get_channel(self):
        if self._channel is None:
            self._channel = self.bot.get_channel(self._channel_id) or await self.bot.fetch_channel(self._channel_id)
        return self._channel

    # ---------------------------------------------------------------- polling
    async def _poll_loop(self):
        await self.bot.wait_until_ready()
        await self._handshake()
        backoff = POLL_INTERVAL

        while True:
            t0 = time.monotonic()
            try:
                # Awaited directly: only one request is ever in flight, so
                # lastMsgID can't be advanced out of order by a stray thread.
                messages = await asyncio.to_thread(self.multiplayerAPI.poll_once)
            except Exception as e:
                self._failures += 1
                backoff = min(MAX_BACKOFF, max(1.0, backoff * 2))
                self.logger.warning("chat poll failed (%d in a row): %s; retry in %.1fs", self._failures, e, backoff)
                if self._failures >= 3:
                    await self._handshake()
                await asyncio.sleep(backoff)
                continue

            self._failures = 0
            self._last_success_ts = time.time()
            self._check_stall()

            if messages:
                await self._handle(messages)
                interval = POLL_INTERVAL
            else:
                interval = IDLE_INTERVAL
            backoff = interval

            # sleep only for what's left of the interval
            await asyncio.sleep(max(0.0, interval - (time.monotonic() - t0)))

    async def _handshake(self):
        try:
            await asyncio.to_thread(self.multiplayerAPI.handshake)
            self._failures = 0
            self._last_msgid = self.multiplayerAPI.lastMsgID
            self._last_msgid_change_ts = time.time()
        except Exception as e:
            self.logger.error("handshake failed: %s", e)

    def _check_stall(self):
        curr = self.multiplayerAPI.lastMsgID
        now = time.time()
        if curr != self._last_msgid:
            self._last_msgid, self._last_msgid_change_ts = curr, now
        elif now - self._last_msgid_change_ts > STALL_SECONDS:
            self.logger.warning("no chat progress for %ds (lastMsgId=%s); re-handshaking", STALL_SECONDS, curr)
            self._last_msgid_change_ts = now          # don't retrigger every tick
            asyncio.create_task(self._handshake())

    async def _handle(self, messages: list[dict]):
        docs, lines = [], []
        for m in messages:
            ts = datetime.fromtimestamp(m["serverTime"], tz=timezone.utc)
            docs.append({
                "accountID": m.get("acid"),
                "callsign": m.get("cs"),
                "message": m.get("msg"),
                "timestamp": ts,
            })
            lines.append(
                f"{GRAY}{ts:%Y-%m-%d %H:%M:%S}{RESET} ({CYAN} {m.get('acid')} {RESET}) | "
                f"{YELLOW} {_clean(m.get('cs'))} {RESET}: {_clean(m.get('msg'))}"
            )

        # Store first, so a Discord failure can never lose the record.
        # pymongo is blocking: run it off the event loop.
        try:
            await asyncio.to_thread(self.collection.insert_many, docs, ordered=False)
        except Exception as e:
            self.logger.error("MongoDB insert failed (%d msgs): %s", len(docs), e)

        for line in lines:
            self._queue.put_nowait(line)

    # ---------------------------------------------------------------- Discord
    async def _send_loop(self):
        await self.bot.wait_until_ready()
        while True:
            first = await self._queue.get()
            await asyncio.sleep(SEND_GAP)               # let a burst accumulate
            lines = [first]
            while not self._queue.empty():
                lines.append(self._queue.get_nowait())

            for chunk in self._chunk(lines):
                try:
                    channel = await self._get_channel()
                    await channel.send(BLOCK_OPEN + chunk + BLOCK_CLOSE,
                                       allowed_mentions=AllowedMentions.none())
                except discord.HTTPException as e:
                    self.logger.error("Discord send failed: %s", e)
                except Exception:
                    self.logger.exception("unexpected error sending chat")

    @staticmethod
    def _chunk(lines: list[str]):
        """Pack lines into bodies that fit in one Discord message."""
        buf, size = [], 0
        for line in lines:
            if len(line) + 1 > MAX_BODY:
                line = line[: MAX_BODY - 2] + "…"
            if size + len(line) + 1 > MAX_BODY:
                yield "\n".join(buf) + "\n"
                buf, size = [], 0
            buf.append(line)
            size += len(line) + 1
        if buf:
            yield "\n".join(buf) + "\n"

    # ---------------------------------------------------------------- heartbeat
    async def _heartbeat_loop(self):
        while True:
            await asyncio.sleep(300)
            now = time.time()
            self.logger.info(
                "[hb] failures=%d queued=%d last_ok_age=%s last_msgid_age=%.0fs myId=%s lastMsgId=%s",
                self._failures, self._queue.qsize(),
                f"{now - self._last_success_ts:.0f}s" if self._last_success_ts else "never",
                now - self._last_msgid_change_ts,
                self.multiplayerAPI.myID, self.multiplayerAPI.lastMsgID,
            )