"""BROKER=redis: the same scorer on Redis Streams with a consumer group.

What this adds over the local queue:
- several scorer processes share one stream (consumer group);
- at-least-once delivery: a message is XACKed only after its result is
  written, so a worker killed mid-message leaves it pending, and a surviving
  worker takes it over with XAUTOCLAIM after CLAIM_IDLE_MS;
- redelivery is harmless because every sink is a Redis hash keyed by
  session_id (or by message id for rejects): writing twice is an upsert.

Roles (python -m geo_risk.redis_mode <role>):
  producer  replay the CSV onto the stream, then set a "done" flag
  worker    score until the producer is done and nothing is pending
  export    write out/scores.csv, quarantine.jsonl, dead_letter.jsonl, metrics.json

Env: REDIS_URL (default redis://localhost:6379/0), CONSUMER_NAME (default
hostname), CLAIM_IDLE_MS (5000), MAX_DELIVERIES (3), MAX_LAG (1000), plus the
local-mode vars.
"""

from __future__ import annotations

import csv
import json
import logging
import os
import socket
import sys
import time
from pathlib import Path

import redis

from geo_risk.model_io import ModelLoadError, load_model
from geo_risk.producer import read_rows, speed_for_duration
from geo_risk.features import parse_ts
from geo_risk.run import SCORE_COLUMNS, _percentiles
from geo_risk.scorer import score_message

STREAM, GROUP = "sessions", "scorers"
DONE_KEY = "sessions:producer_done"
SCORES, QUARANTINE, DEAD = "out:scores", "out:quarantine", "out:dead_letter"
STATS = "stats:"  # + consumer name -> hash of counters
log = logging.getLogger("redis_mode")


def connect() -> redis.Redis:
    return redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://localhost:6379/0"),
                                decode_responses=True)


def ensure_group(r: redis.Redis) -> None:
    """Create the consumer group from the start of the stream (idempotent)."""
    try:
        r.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


def group_lag(r: redis.Redis) -> int:
    """Entries not yet delivered to the group plus delivered-but-unacked ones."""
    info = next((g for g in r.xinfo_groups(STREAM) if g["name"] == GROUP), None)
    if info is None:
        return 0
    return int(info.get("lag") or 0) + int(info.get("pending") or 0)


# ---------------------------------------------------------------- producer
def producer() -> int:
    r = connect()
    ensure_group(r)
    rows = read_rows(os.environ.get("INPUT_PATH", "data/stream_sessions.csv"))
    speed = (float(os.environ["REPLAY_SPEED"]) if os.environ.get("REPLAY_SPEED")
             else speed_for_duration(rows, float(os.environ.get("REPLAY_SECONDS", "60"))))
    max_lag = int(os.environ.get("MAX_LAG", "1000"))
    log.info("replaying %d records at %.0fx", len(rows), speed)
    prev_ts = None
    for i, row in enumerate(rows, 1):
        ts = parse_ts(row.get("event_ts"))
        if speed > 0 and ts and prev_ts:
            time.sleep(max(0.0, (ts - prev_ts).total_seconds()) / speed)
        prev_ts = ts or prev_ts
        # Back-pressure: like the bounded local queue, wait rather than let
        # the stream grow without limit when scorers fall behind.
        while i % 100 == 0 and group_lag(r) > max_lag:
            time.sleep(0.05)
        r.xadd(STREAM, {"raw": json.dumps(row), "enqueued_at": time.time()})
    r.set(DONE_KEY, 1)
    log.info("producer done: %d records", len(rows))
    return 0


# ---------------------------------------------------------------- worker
def worker() -> int:
    try:
        model, meta = load_model(os.environ.get("MODEL_DIR", "models"))
    except ModelLoadError as e:
        log.error("FATAL: %s", e)
        return 2
    r = connect()
    ensure_group(r)
    me = os.environ.get("CONSUMER_NAME") or socket.gethostname()
    claim_idle = int(os.environ.get("CLAIM_IDLE_MS", "5000"))
    max_deliveries = int(os.environ.get("MAX_DELIVERIES", "3"))
    log.info("worker %s started, model %s", me, meta["model_version"])

    while True:
        claimed = claim_stale(r, me, claim_idle, max_deliveries)
        fresh = r.xreadgroup(GROUP, me, {STREAM: ">"}, count=10, block=1000)
        batch = claimed + (fresh[0][1] if fresh else [])
        for msg_id, fields in batch:
            handle(r, me, msg_id, fields, model, meta)
        if not batch and r.get(DONE_KEY) and group_lag(r) == 0:
            log.info("%s: stream drained, exiting", me)
            return 0


def claim_stale(r: redis.Redis, me: str, claim_idle: int, max_deliveries: int) -> list:
    """Take over messages a dead consumer left unacked; return those still worth scoring.

    A message that has already been delivered more than max_deliveries times
    probably kills whoever processes it (e.g. OOM). Scoring it again would
    take down this worker too, and then the next one, so it is moved to the
    dead letter as 'max_deliveries_exceeded' and acked instead.
    """
    _, claimed, _ = r.xautoclaim(STREAM, GROUP, me, min_idle_time=claim_idle, count=50)
    if not claimed:
        return []
    log.warning("%s claimed %d stale messages", me, len(claimed))
    r.hincrby(STATS + me, "claimed", len(claimed))
    keep = []
    for msg_id, fields in claimed:
        info = r.xpending_range(STREAM, GROUP, min=msg_id, max=msg_id, count=1)
        deliveries = int(info[0]["times_delivered"]) if info else 0
        if deliveries > max_deliveries:
            reason = f"max_deliveries_exceeded:{deliveries}"
            try:  # keep raw a dict like other dead-letter entries
                raw = json.loads(fields.get("raw", ""))
            except json.JSONDecodeError:
                raw = {"_unparsed": fields.get("raw")}
            r.hset(DEAD, msg_id, json.dumps({"reasons": [reason], "raw": raw}))
            r.hincrby(STATS + me, "poison", 1)
            r.xack(STREAM, GROUP, msg_id)
            log.error("%s dead-lettered poison message %s (%s)", me, msg_id, reason)
        else:
            keep.append((msg_id, fields))
    return keep


def handle(r: redis.Redis, me: str, msg_id: str, fields: dict, model, meta) -> None:
    """Score, write the result (upsert), then ACK. Never raises on bad content."""
    wait_ms = (time.time() - float(fields.get("enqueued_at", time.time()))) * 1000
    try:
        raw = json.loads(fields.get("raw", ""))
    except json.JSONDecodeError:
        raw = None
    result = score_message({"raw": raw}, model, meta)
    record = {"reasons": result["reasons"], "raw": result["raw"]}
    if result["status"] == "rejected":
        r.hset(DEAD, msg_id, json.dumps(record))
        log.warning("rejected %s: %s", msg_id, result["reasons"])
    else:
        row = {**result["row"], "queue_wait_ms": round(wait_ms, 3), "worker": me}
        r.hset(SCORES, row["session_id"], json.dumps(row))
        if row["degraded"]:
            r.hset(QUARANTINE, row["session_id"], json.dumps(record))
    r.hincrby(STATS + me, "processed", 1)
    r.xack(STREAM, GROUP, msg_id)  # only after the write: at-least-once


# ---------------------------------------------------------------- export
def export() -> int:
    """Dump the Redis sinks to the same files local mode writes."""
    r = connect()
    out = Path(os.environ.get("OUT_DIR", "out"))
    out.mkdir(parents=True, exist_ok=True)
    rows = [json.loads(v) for v in r.hvals(SCORES)]
    rows.sort(key=lambda x: x["session_id"])
    with open(out / "scores.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=SCORE_COLUMNS, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    for key, name in [(QUARANTINE, "quarantine.jsonl"), (DEAD, "dead_letter.jsonl")]:
        (out / name).write_text("".join(v + "\n" for v in r.hvals(key)))

    workers = {k[len(STATS):]: r.hgetall(k) for k in r.scan_iter(STATS + "*")}
    metrics = {
        "received": r.xlen(STREAM), "scored": len(rows),
        "degraded": sum(x["degraded"] for x in rows), "rejected": r.hlen(DEAD),
        "duplicates": len(rows) - len({x["session_id"] for x in rows}),  # 0 by construction (hash)
        "redelivered_claimed": sum(int(s.get("claimed", 0)) for s in workers.values()),
        "wall_seconds": None, "throughput_per_s": None,
        "score_ms": _percentiles([x["score_ms"] for x in rows]),
        "queue_wait_ms": _percentiles([x["queue_wait_ms"] for x in rows]),
        "max_queue_depth": None, "queue_capacity": None, "replay_speed": None,
        "pending_unacked": group_lag(r),
        "workers": workers,
        "scored_by_worker": {w: sum(x["worker"] == w for x in rows) for w in workers},
    }
    (out / "metrics.json").write_text(json.dumps(metrics, indent=2) + "\n")
    print(json.dumps({k: metrics[k] for k in
                      ("received", "scored", "degraded", "rejected", "duplicates",
                       "redelivered_claimed", "pending_unacked", "workers", "scored_by_worker")}, indent=2))
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    roles = {"producer": producer, "worker": worker, "export": export}
    if len(sys.argv) != 2 or sys.argv[1] not in roles:
        sys.exit(f"usage: python -m geo_risk.redis_mode {{{'|'.join(roles)}}}")
    sys.exit(roles[sys.argv[1]]())
