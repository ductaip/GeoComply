"""Replay a sessions CSV onto the broker, in file (= event_ts) order.

REPLAY_SPEED=0 sends as fast as the scorer accepts; REPLAY_SPEED=N sleeps
the real gap between consecutive event_ts divided by N (N=60 -> one stream
minute per second). Rows are sent as raw string dicts: parsing and
validation are the scorer's job, exactly as with a real upstream.
"""

from __future__ import annotations

import csv
import logging
import time

from geo_risk.features import parse_ts

log = logging.getLogger("producer")


def replay(path: str, broker, speed: float = 0.0) -> int:
    """Publish every row; return the count. A bad timestamp never stops the replay."""
    sent, prev_ts = 0, None
    with open(path, newline="") as f:
        for row in csv.DictReader(f):
            ts = parse_ts(row.get("event_ts"))
            if speed > 0 and ts and prev_ts:
                time.sleep(max(0.0, (ts - prev_ts).total_seconds()) / speed)
            prev_ts = ts or prev_ts
            broker.publish({"raw": row, "enqueued_at": time.perf_counter()})
            sent += 1
    broker.close()
    log.info("producer done: %d records published", sent)
    return sent
