from discord import AllowedMentions
from discord.ext import tasks, commands
import asyncio
import time
from datetime import datetime

from tools.multiplayer_api import MultiplayerAPI
from cogs.config import Config

ANSI_GRAY = "\u001b[0;37m"
ANSI_CYAN = "\u001b[0;36m"
ANSI_YELLOW = "\u001b[0;33m"
ANSI_RESET = "\u001b[0m"

DISCORD_LIMIT = 2000
CODE_WRAP = len("```ansi\n```")

# Log how long each pollChat / flushMongo / flushDiscord tick took.
# LOG_IDLE_FLUSHES=False skips flush ticks that had nothing to write,
# which otherwise add ~3 log lines per second of pure noise.
LOG_LOOP_TIMES = True
LOG_IDLE_FLUSHES = False


class ChatLogging(commands.Cog):
    """
    Three independent loops so a slow step never delays the others:

      pollChat     (0.5 s) - only fetches new GeoFS chat and queues it
      flushMongo   (0.5 s) - writes queued messages to MongoDB off the event loop
      flushDiscord (1.5 s) - batches queued lines into as few Discord messages as possible
    """

    def __init__(self, bot, SessionID, AccountID, MongoDBDatabase, Logger):
        self.bot = bot
        self.logger = Logger
        self.multiplayerAPI = MultiplayerAPI(SessionID, AccountID)
        self.config = Config(self.bot)
        self.collection = MongoDBDatabase["chat_messages"]

        self._pending_docs: list[dict] = []    # waiting for MongoDB
        self._pending_lines: list[str] = []    # waiting for Discord
        self._chat_channel = None

        self._failures = 0
        self._last_success_ts = 0.0
        self._last_msgid = None
        self._last_msgid_change_ts = time.time()
        self._tick_seq = 0
        self._slow_ticks = 0

    async def cog_load(self):
        cfg = self.config.load_config()   # read once, not on every tick
        if not cfg["displayChat"]:
            return
        self._chat_channel_id = cfg["chatLogChannel"]
        try:
            await asyncio.to_thread(self.multiplayerAPI.handshake)
        except Exception as e:
            self.logger.error("Handshake failed at startup: %s", e)
            return
        self._last_msgid = getattr(self.multiplayerAPI, "lastMsgID", None)
        self._last_msgid_change_ts = time.time()
        self.pollChat.start()
        self.flushMongo.start()
        self.flushDiscord.start()
        self.chatHeartbeat.start()

    async def cog_unload(self):
        for loop in (self.pollChat, self.flushMongo, self.flushDiscord, self.chatHeartbeat):
            loop.cancel()
        # write out anything still buffered
        await self._write_mongo()
        await self._send_discord()

    # ------------------------------------------------------------------ polling
    @tasks.loop(seconds=0.5)
    async def pollChat(self):
        self._tick_seq += 1
        tick_id = self._tick_seq
        loop_start = time.perf_counter()
        status = {"result": "ok", "msgs": 0, "fetch": 0.0}
        try:
            await self._poll_once(tick_id, status)
        finally:
            if LOG_LOOP_TIMES:
                self.logger.info(
                    "[pollChat] tick %d took %.3fs (getMessages=%.3fs) result=%s msgs=%d",
                    tick_id, time.perf_counter() - loop_start, status["fetch"],
                    status["result"], status["msgs"],
                )

    async def _poll_once(self, tick_id, status):
        t0 = time.monotonic()
        try:
            messages = await asyncio.to_thread(self.multiplayerAPI.getMessages)
        except TimeoutError:
            # getMessages' own 20 s soft deadline; no asyncio.wait_for here,
            # because cancelling the await would NOT stop the worker thread and
            # the next tick would start a second getMessages racing on lastMsgID.
            status["result"], status["fetch"] = "timeout", time.monotonic() - t0
            await self._on_poll_failure(tick_id)
            return
        except Exception:
            status["result"], status["fetch"] = "error", time.monotonic() - t0
            self.logger.exception("[tick %d] getMessages error", tick_id)
            await self._on_poll_failure(tick_id)
            return

        elapsed = time.monotonic() - t0
        status["fetch"], status["msgs"] = elapsed, len(messages)
        if elapsed > 0.5:
            self._slow_ticks += 1
        self.logger.debug("[tick %d] getMessages %.2fs msgs=%d", tick_id, elapsed, len(messages))
        self._failures = 0
        self._last_success_ts = time.time()
        await self._watchdog(tick_id)

        for msg in messages:
            timestamp = datetime.fromtimestamp(msg["serverTime"])
            self._pending_docs.append({
                "accountID": msg.get("acid"),
                "callsign": msg.get("cs"),
                "message": msg.get("msg"),
                "timestamp": timestamp,
            })
            self._pending_lines.append(
                f"{ANSI_GRAY}{timestamp}{ANSI_RESET} "
                f"({ANSI_CYAN} {msg.get('acid')} {ANSI_RESET}) | "
                f"{ANSI_YELLOW} {msg.get('cs')} {ANSI_RESET}: {msg.get('msg')}"
            )

    async def _on_poll_failure(self, tick_id):
        self._failures += 1
        self.logger.warning("[tick %d] getMessages failed (failures=%d)", tick_id, self._failures)
        if self._failures >= 3:
            await self._rehandshake(tick_id, "3 consecutive failures")

    async def _watchdog(self, tick_id):
        curr = getattr(self.multiplayerAPI, "lastMsgID", None)
        now = time.time()
        if curr != self._last_msgid:
            self._last_msgid = curr
            self._last_msgid_change_ts = now
        elif now - self._last_msgid_change_ts > 600:
            await self._rehandshake(tick_id, f"no chat progress for 10m (lastMsgId={curr})")

    async def _rehandshake(self, tick_id, reason):
        self.logger.warning("[tick %d] re-handshake: %s", tick_id, reason)
        try:
            await asyncio.to_thread(self.multiplayerAPI.handshake)
            self._failures = 0
            self._last_msgid = getattr(self.multiplayerAPI, "lastMsgID", None)
            self._last_msgid_change_ts = time.time()
            self.logger.info("[tick %d] re-handshake ok (lastMsgId=%s)", tick_id, self._last_msgid)
        except Exception as e:
            self.logger.error("[tick %d] re-handshake failed: %s", tick_id, e)

    # ------------------------------------------------------------------ MongoDB
    @tasks.loop(seconds=0.5)
    async def flushMongo(self):
        t0 = time.perf_counter()
        count, ok = await self._write_mongo()
        if LOG_LOOP_TIMES and (count or LOG_IDLE_FLUSHES):
            self.logger.info(
                "[flushMongo] took %.3fs docs=%d result=%s",
                time.perf_counter() - t0, count, "ok" if ok else "failed",
            )

    async def _write_mongo(self):
        """Returns (docs attempted, succeeded)."""
        if not self._pending_docs:
            return 0, True
        docs, self._pending_docs = self._pending_docs, []
        try:
            # pymongo is blocking; run it in a worker thread so it never stalls
            # the event loop (and with it the poll loop and the Discord gateway).
            await asyncio.to_thread(self.collection.insert_many, docs, ordered=False)
            return len(docs), True
        except Exception as e:
            self.logger.error("MongoDB insert of %d chat docs failed: %s", len(docs), e)
            # put them back at the front so they are retried next flush
            self._pending_docs = docs + self._pending_docs
            return len(docs), False

    # ------------------------------------------------------------------ Discord
    @tasks.loop(seconds=1.5)
    async def flushDiscord(self):
        t0 = time.perf_counter()
        lines, sent, ok = await self._send_discord()
        if LOG_LOOP_TIMES and (lines or LOG_IDLE_FLUSHES):
            self.logger.info(
                "[flushDiscord] took %.3fs lines=%d messages_sent=%d result=%s",
                time.perf_counter() - t0, lines, sent, "ok" if ok else "failed",
            )

    async def _get_channel(self):
        if self._chat_channel is None:
            ch = self.bot.get_channel(self._chat_channel_id)
            self._chat_channel = ch or await self.bot.fetch_channel(self._chat_channel_id)
        return self._chat_channel

    async def _send_discord(self):
        """Returns (lines attempted, Discord messages sent, succeeded)."""
        if not self._pending_lines:
            return 0, 0, True
        lines, self._pending_lines = self._pending_lines, []
        sent = 0
        try:
            channel = await self._get_channel()
            for chunk in self._chunk(lines):
                await channel.send(f"```ansi\n{chunk}```", allowed_mentions=AllowedMentions.none())
                sent += 1
            return len(lines), sent, True
        except Exception as e:
            self.logger.error("Discord chat send failed (%d lines dropped from Discord, still in DB): %s",
                              len(lines), e)
            return len(lines), sent, False

    @staticmethod
    def _chunk(lines):
        """Pack lines into blocks that fit Discord's 2000-char message limit."""
        budget = DISCORD_LIMIT - CODE_WRAP
        buf, size = [], 0
        for line in lines:
            line = line[:budget - 1]
            if size + len(line) + 1 > budget and buf:
                yield "\n".join(buf) + "\n"
                buf, size = [], 0
            buf.append(line)
            size += len(line) + 1
        if buf:
            yield "\n".join(buf) + "\n"

    # ------------------------------------------------------------------ misc
    @pollChat.before_loop
    @flushDiscord.before_loop
    async def _wait_ready(self):
        await self.bot.wait_until_ready()

    @pollChat.error
    async def _poll_error(self, error):
        self.logger.error("pollChat loop crashed: %s", error)

    @tasks.loop(minutes=5)
    async def chatHeartbeat(self):
        last_ok_age = time.time() - self._last_success_ts if self._last_success_ts else None
        msg_age = time.time() - self._last_msgid_change_ts if self._last_msgid_change_ts else None
        self.logger.info(
            "[hb] failures=%d slow_ticks(>0.5s)=%d pending_db=%d pending_discord=%d "
            "last_ok_age=%s last_msgid_age=%s myId=%s lastMsgId=%s",
            self._failures, self._slow_ticks, len(self._pending_docs), len(self._pending_lines),
            f"{last_ok_age:.0f}s" if last_ok_age is not None else "never",
            f"{msg_age:.0f}s" if msg_age is not None else "never",
            getattr(self.multiplayerAPI, "myID", None),
            getattr(self.multiplayerAPI, "lastMsgID", None),
        )
        self._slow_ticks = 0