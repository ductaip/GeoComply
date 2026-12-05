"""Print a human summary of the pipeline outputs in OUT_DIR."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pandas as pd


def main() -> int:
    out = Path(os.environ.get("OUT_DIR", "out"))
    paths = [out / "scores.csv", out / "dead_letter.jsonl", out / "metrics.json"]
    missing = [str(p) for p in paths if not p.exists()]
    if missing:
        print(f"missing {missing}; run `make run` first", file=sys.stderr)
        return 1

    scores = pd.read_csv(paths[0])
    dead = [json.loads(line) for line in paths[1].read_text().splitlines() if line]
    m = json.loads(paths[2].read_text())

    print(f"scores.csv        rows={len(scores)}  unique session_id={scores.session_id.nunique()}")
    print(f"decisions         {scores.decision.value_counts().to_dict()}")
    print(f"degraded          {int(scores.degraded.sum())}")
    actions = pd.Series([d['action'] for d in dead]).value_counts().to_dict() if dead else {}
    print(f"dead_letter.jsonl {len(dead)} lines {actions}")
    print(f"received={m['received']} scored={m['scored']} rejected={m['rejected']} "
          f"duplicates={m['duplicates']}")
    print(f"score latency ms  {m['score_latency_ms']}")
    print(f"end-to-end ms     {m['end_to_end_latency_ms']}")
    print(f"throughput        {m['throughput_per_s']} records/s over {m['wall_seconds']} s, "
          f"max queue depth {m['max_queue_depth']}")
    print("\nDegraded / rejected records:")
    for d in dead:
        print(f"  {d['action']:<16} {(d['raw'] or {}).get('session_id')}  {d['reasons']}")
    print("\nTop 10 risk:")
    print(scores.nlargest(10, "risk_score")[["session_id", "risk_score", "decision", "degraded"]]
          .to_string(index=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
