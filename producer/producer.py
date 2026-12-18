"""Binance WebSocket -> Kafka producer.

Reads the combined ethusdt@trade / ethusdt@bookTicker stream and writes each
event as JSON to its Kafka topic. Every message gets `ingest_ts` (ms, UTC),
because bookTicker events carry no event time of their own.
bookTicker is throttled to one message per BOOK_MIN_INTERVAL_MS.
"""

import asyncio
import json
import logging
import os
import pathlib
import signal
import time

import websockets
from confluent_kafka import Producer

WS_URL = os.environ.get(
    "BINANCE_WS_URL",
    "wss://data-stream.binance.vision/stream?streams=ethusdt@trade/ethusdt@bookTicker",
)
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:19092")
TOPIC_TRADES = os.environ.get("TOPIC_TRADES", "binance.ethusdt.trades")
TOPIC_BOOK = os.environ.get("TOPIC_BOOK", "binance.ethusdt.book")
BOOK_MIN_INTERVAL_MS = int(os.environ.get("BOOK_MIN_INTERVAL_MS", "1000"))
# Binance drops connections after 24 h; reconnect a bit earlier on our own terms.
MAX_CONNECTION_S = 23 * 3600
HEARTBEAT = pathlib.Path("/tmp/heartbeat")

log = logging.getLogger("producer")


def delivery_report(err, msg):
    if err is not None:
        log.error("delivery failed for %s: %s", msg.topic(), err)


class Forwarder:
    def __init__(self, producer: Producer):
        self.producer = producer
        self.last_book_ms = 0
        self.sent = 0

    def handle(self, raw: str) -> None:
        msg = json.loads(raw)
        stream, data = msg.get("stream", ""), msg.get("data")
        if data is None:
            return
        now_ms = int(time.time() * 1000)

        if stream.endswith("@trade"):
            topic = TOPIC_TRADES
        elif stream.endswith("@bookTicker"):
            if now_ms - self.last_book_ms < BOOK_MIN_INTERVAL_MS:
                return
            self.last_book_ms = now_ms
            topic = TOPIC_BOOK
        else:
            return

        data["ingest_ts"] = now_ms
        self.producer.produce(
            topic,
            key=data.get("s", "ETHUSDT"),
            value=json.dumps(data, separators=(",", ":")),
            on_delivery=delivery_report,
        )
        self.producer.poll(0)
        self.sent += 1
        if self.sent % 200 == 0:
            HEARTBEAT.touch()
        if self.sent % 5000 == 0:
            log.info("sent %d messages", self.sent)


async def run(stop: asyncio.Event) -> None:
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 50,
        "client.id": "binance-producer",
    })
    forwarder = Forwarder(producer)
    backoff = 1

    while not stop.is_set():
        try:
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=60) as ws:
                log.info("connected to Binance: %s", WS_URL)
                HEARTBEAT.touch()
                backoff = 1
                started = time.monotonic()
                while not stop.is_set() and time.monotonic() - started < MAX_CONNECTION_S:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=5)
                    except asyncio.TimeoutError:
                        continue
                    forwarder.handle(raw)
                log.info("planned reconnect")
        except (OSError, websockets.exceptions.WebSocketException) as exc:
            log.warning("connection error: %s, retrying in %ds", exc, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)

    log.info("flushing producer")
    producer.flush(10)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = asyncio.Event()
    loop = asyncio.new_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    loop.run_until_complete(run(stop))


if __name__ == "__main__":
    main()
