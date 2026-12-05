"""Replay a sessions CSV onto the broker, in file (= event_ts) order.

Pacing keeps the real gaps between consecutive event_ts, compressed by a
speed factor:
  REPLAY_SPEED=N  -> N x real time (REPLAY_SPEED=0: no sleeping, as fast as possible)
  unset           -> speed chosen so the whole file spans REPLAY_SECONDS (default 60);
                     the stream covers ~60 days, so this is ~86,000x.
Rows are sent as raw string dicts: parsing and validation are the scorer's
job, exactly as with a real upstream.
"""

from __future__ import annotations

import csv
import logging
import time

from geo_risk.features import parse_ts

log = logging.getLogger("producer")


def speed_for_duration(rows: list[dict], seconds: float) -> float:
    """Speed factor that replays the rows' event_ts span in `seconds` of wall time."""
    stamps = [t for t in (parse_ts(r.get("event_ts")) for r in rows) if t]
    if len(stamps) < 2 or seconds <= 0:
        return 0.0
    return (max(stamps) - min(stamps)).total_seconds() / seconds


def read_rows(path: str) -> list[dict]:
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def replay(rows: list[dict], broker, speed: float = 0.0) -> int:
    """Publish every row; return the count. A bad timestamp never stops the replay.

    An unexpected error still propagates to the caller, but only after the
    stream has been closed.

    broker.publish blocks when the queue is full, so a slow scorer slows the
    producer down (back-pressure) and nothing is dropped.
    """
    sent, prev_ts = 0, None
    try:
        for row in rows:
            ts = parse_ts(row.get("event_ts"))
            if speed > 0 and ts and prev_ts:
                time.sleep(max(0.0, (ts - prev_ts).total_seconds()) / speed)
            prev_ts = ts or prev_ts
            broker.publish({"raw": row, "enqueued_at": time.perf_counter()})
            sent += 1
    finally:
        # Always signal end of stream, even if the loop raised: otherwise the
        # scorer would block on the queue forever.
        broker.close()
        log.info("producer stopped: %d records published", sent)
    return sent
