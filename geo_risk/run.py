"""Entrypoint: load model, replay the stream, score, write outputs.

Config (env var -> default):
  BROKER=local  INPUT_PATH=data/stream_sessions.csv  MODEL_DIR=models
  OUT_DIR=out   REPLAY_SPEED=0  LOG_EVERY=500

Outputs in OUT_DIR:
  scores.csv         one row per scored session
  dead_letter.jsonl  rejected records and copies of degraded ones, with reasons
  metrics.json       counts, latency percentiles, throughput, max queue depth

Exit codes: 0 ok, 2 model could not be loaded/verified (fail fast).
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
from geo_risk.producer import replay
from geo_risk.scorer import score_message

SCORE_COLUMNS = ["session_id", "risk_score", "decision", "degraded", "issues",
                 "model_version", "latency_ms"]
log = logging.getLogger("scorer")


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    input_path = os.environ.get("INPUT_PATH", "data/stream_sessions.csv")
    out_dir = Path(os.environ.get("OUT_DIR", "out"))
    speed = float(os.environ.get("REPLAY_SPEED", "0"))
    log_every = int(os.environ.get("LOG_EVERY", "500"))

    try:
        model, meta = load_model(os.environ.get("MODEL_DIR", "models"))
    except ModelLoadError as e:
        log.error("FATAL: %s", e)
        return 2
    log.info("loaded model %s (threshold %.4f)", meta["model_version"], meta["threshold"])

    broker = make_broker(os.environ.get("BROKER", "local"))
    producer = threading.Thread(target=replay, args=(input_path, broker, speed), daemon=True)

    out_dir.mkdir(parents=True, exist_ok=True)
    counts = {"received": 0, "scored": 0, "degraded": 0, "rejected": 0, "duplicates": 0}
    latencies, end_to_end, seen, max_depth = [], [], set(), 0
    started = time.perf_counter()
    producer.start()

    with open(out_dir / "scores.csv", "w", newline="") as sf, \
         open(out_dir / "dead_letter.jsonl", "w") as df:
        writer = csv.DictWriter(sf, fieldnames=SCORE_COLUMNS)
        writer.writeheader()
        for message in broker.consume():
            counts["received"] += 1
            max_depth = max(max_depth, broker.depth())
            result = score_message(message, model, meta)

            if result["dead_letter"]:
                df.write(json.dumps(result["dead_letter"]) + "\n")
                log.warning("%s %s: %s", result["dead_letter"]["action"],
                            (message.get("raw") or {}).get("session_id"),
                            result["dead_letter"]["reasons"])
            row = result["row"]
            if row is None:
                counts["rejected"] += 1
            elif row["session_id"] in seen:  # idempotent sink: redelivery must not duplicate
                counts["duplicates"] += 1
            else:
                seen.add(row["session_id"])
                writer.writerow(row)
                counts["scored"] += 1
                counts["degraded"] += row["degraded"]
                latencies.append(row["latency_ms"])
                end_to_end.append((time.perf_counter() - message["enqueued_at"]) * 1000)

            if counts["received"] % log_every == 0:
                log.info("progress %s queue_depth=%d", counts, broker.depth())

    producer.join()
    elapsed = time.perf_counter() - started
    metrics = {
        **counts,
        "wall_seconds": round(elapsed, 3),
        "throughput_per_s": round(counts["received"] / elapsed, 1) if elapsed else None,
        "score_latency_ms": _percentiles(latencies),
        "end_to_end_latency_ms": _percentiles(end_to_end),
        "max_queue_depth": max_depth,
        "model_version": meta["model_version"],
        "replay_speed": speed,
    }
    (out_dir / "metrics.json").write_text(json.dumps(metrics, indent=2) + "\n")
    log.info("done %s", json.dumps(metrics))
    return 0


def _percentiles(values: list[float]) -> dict:
    if not values:
        return {}
    arr = np.asarray(values)
    return {k: round(float(np.percentile(arr, q)), 3) for k, q in
            [("p50", 50), ("p95", 95), ("p99", 99), ("max", 100)]}


if __name__ == "__main__":
    sys.exit(main())
