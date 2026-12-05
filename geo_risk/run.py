"""Entrypoint: load model, replay the stream, score, write outputs.

Config (env var -> default):
  BROKER=local  INPUT_PATH=data/stream_sessions.csv  MODEL_DIR=models  OUT_DIR=out
  REPLAY_SECONDS=60  (replay the whole event_ts span in ~60 s of wall time)
  REPLAY_SPEED       (overrides REPLAY_SECONDS; 0 = as fast as possible)
  LOG_EVERY=500

Outputs in OUT_DIR:
  scores.csv         one row per scored session (incl. degraded ones)
  quarantine.jsonl   scored-but-degraded records: raw record + reasons
  dead_letter.jsonl  rejected records (not scored): raw record + reason
  metrics.json       counts, queue_wait_ms / score_ms percentiles, throughput, max queue depth

Exit codes: 0 ok, 1 producer failed mid-stream (outputs cover the records received),
            2 model could not be loaded/verified (fail fast).
"""

from __future__ import annotations

import csv
import json
import logging
import os
import sys
import threading
import time
from pathlib import Path

import numpy as np

from geo_risk.broker import make_broker
from geo_risk.model_io import ModelLoadError, load_model
from geo_risk.producer import read_rows, replay, speed_for_duration
from geo_risk.scorer import score_message

SCORE_COLUMNS = ["session_id", "risk_score", "decision", "degraded", "issues",
                 "model_version", "score_ms"]
log = logging.getLogger("scorer")


def replay_speed(rows: list[dict]) -> float:
    if os.environ.get("REPLAY_SPEED", "") != "":
        return float(os.environ["REPLAY_SPEED"])
    return speed_for_duration(rows, float(os.environ.get("REPLAY_SECONDS", "60")))


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    out_dir = Path(os.environ.get("OUT_DIR", "out"))
    log_every = int(os.environ.get("LOG_EVERY", "500"))

    try:
        model, meta = load_model(os.environ.get("MODEL_DIR", "models"))
    except ModelLoadError as e:
        log.error("FATAL: %s", e)
        return 2
    log.info("loaded model %s (threshold %.4f)", meta["model_version"], meta["threshold"])

    rows = read_rows(os.environ.get("INPUT_PATH", "data/stream_sessions.csv"))
    speed = replay_speed(rows)
    log.info("replaying %d records at speed %.0fx (0 = unthrottled)", len(rows), speed)
    broker = make_broker(os.environ.get("BROKER", "local"))
    producer_error: list[str] = []

    def produce() -> None:
        try:
            replay(rows, broker, speed)
        except Exception as e:  # recorded, then reported via exit code after outputs are written
            log.exception("producer failed")
            producer_error.append(f"{type(e).__name__}: {e}")

    producer = threading.Thread(target=produce, daemon=True)

    out_dir.mkdir(parents=True, exist_ok=True)
    counts = {"received": 0, "scored": 0, "degraded": 0, "rejected": 0, "duplicates": 0}
    score_ms, queue_wait_ms, seen, max_depth = [], [], set(), 0
    started = time.perf_counter()
    producer.start()

    with open(out_dir / "scores.csv", "w", newline="") as sf, \
         open(out_dir / "quarantine.jsonl", "w") as qf, \
         open(out_dir / "dead_letter.jsonl", "w") as df:
        writer = csv.DictWriter(sf, fieldnames=SCORE_COLUMNS)
        writer.writeheader()
        for message in broker.consume():
            counts["received"] += 1
            queue_wait_ms.append((time.perf_counter() - message["enqueued_at"]) * 1000)
            max_depth = max(max_depth, broker.depth())
            result = score_message(message, model, meta)
            sid = (result["raw"] or {}).get("session_id") if isinstance(result["raw"], dict) else None

            if result["status"] == "rejected":
                counts["rejected"] += 1
                df.write(json.dumps({"reasons": result["reasons"], "raw": result["raw"]}) + "\n")
                log.warning("rejected %s: %s", sid, result["reasons"])
            elif result["row"]["session_id"] in seen:  # idempotent sink: redelivery must not duplicate
                counts["duplicates"] += 1
            else:
                row = result["row"]
                seen.add(row["session_id"])
                writer.writerow(row)
                counts["scored"] += 1
                score_ms.append(row["score_ms"])
                if row["degraded"]:
                    counts["degraded"] += 1
                    qf.write(json.dumps({"reasons": result["reasons"], "raw": result["raw"]}) + "\n")
                    log.warning("degraded %s: %s", sid, result["reasons"])

            if counts["received"] % log_every == 0:
                log.info("progress %s queue_depth=%d", counts, broker.depth())

    producer.join()
    elapsed = time.perf_counter() - started
    metrics = {
        **counts,
        "wall_seconds": round(elapsed, 3),
        "throughput_per_s": round(counts["received"] / elapsed, 1) if elapsed else None,
        "score_ms": _percentiles(score_ms),
        "queue_wait_ms": _percentiles(queue_wait_ms),
        "max_queue_depth": max_depth,
        "queue_capacity": broker.capacity,
        "replay_speed": round(speed, 1),
        "model_version": meta["model_version"],
        "producer_error": producer_error[0] if producer_error else None,
    }
    (out_dir / "metrics.json").write_text(json.dumps(metrics, indent=2) + "\n")
    log.info("done %s", json.dumps(metrics))
    if producer_error:
        log.error("producer failed after %d records; outputs cover only those", counts["received"])
        return 1
    return 0


def _percentiles(values: list[float]) -> dict:
    if not values:
        return {}
    arr = np.asarray(values)
    return {k: round(float(np.percentile(arr, q)), 3) for k, q in
            [("p50", 50), ("p95", 95), ("p99", 99), ("max", 100)]}


if __name__ == "__main__":
    sys.exit(main())
