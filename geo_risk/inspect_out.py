"""Print a human summary of the pipeline outputs in OUT_DIR."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pandas as pd


def read_jsonl(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def main() -> int:
    out = Path(os.environ.get("OUT_DIR", "out"))
    names = ["scores.csv", "quarantine.jsonl", "dead_letter.jsonl", "metrics.json"]
    missing = [n for n in names if not (out / n).exists()]
    if missing:
        print(f"missing {missing} in {out}; run `make run` first", file=sys.stderr)
        return 1

    scores = pd.read_csv(out / "scores.csv")
    quarantine, dead = read_jsonl(out / "quarantine.jsonl"), read_jsonl(out / "dead_letter.jsonl")
    m = json.loads((out / "metrics.json").read_text())

    print(f"scores.csv         rows={len(scores)}  unique session_id={scores.session_id.nunique()}")
    print(f"decisions          {scores.decision.value_counts().to_dict()}")
    print(f"degraded (scored)  {int(scores.degraded.sum())}  -> quarantine.jsonl lines={len(quarantine)}")
    print(f"rejected (no score) dead_letter.jsonl lines={len(dead)}")
    print(f"received={m['received']} scored={m['scored']} rejected={m['rejected']} "
          f"duplicates={m['duplicates']}")
    print(f"score_ms           {m['score_ms']}")
    print(f"queue_wait_ms      {m['queue_wait_ms']}")
    if m.get("wall_seconds") is not None:
        print(f"throughput         {m['throughput_per_s']} records/s over {m['wall_seconds']} s "
              f"(replay speed {m['replay_speed']}x), max queue depth "
              f"{m['max_queue_depth']}/{m['queue_capacity']}")
    if "workers" in m:  # redis mode
        print(f"redis workers      scored_by_worker={m['scored_by_worker']} "
              f"redelivered_claimed={m['redelivered_claimed']} pending_unacked={m['pending_unacked']}")
    print("\nQuarantined (scored, degraded):")
    for q in quarantine:
        print(f"  {q['raw'].get('session_id')}  {q['reasons']}")
    print("Dead letter (rejected):" + ("" if dead else " none"))
    for d in dead:
        print(f"  {(d['raw'] or {}).get('session_id')!r}  {d['reasons']}")
    print("\nTop 10 risk:")
    print(scores.nlargest(10, "risk_score")[["session_id", "risk_score", "decision", "degraded"]]
          .to_string(index=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
