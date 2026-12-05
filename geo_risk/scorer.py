"""Score one message; never raise.

Policy for bad records ("score when you can, quarantine when you can't"):
- a damaged field (truncated JSON, empty/bad timestamp, text in a numeric
  column) becomes NaN, is imputed like any missing value, and the session is
  scored with degraded=true. Dropping it would hide exactly the sessions most
  likely to be tampered with. A copy goes to the dead-letter file for review.
- no session_id, or anything unexpected: rejected to the dead-letter file,
  not scored, because there is no key to write a score against.
"""

from __future__ import annotations

import time

import pandas as pd

from geo_risk.features import FEATURE_NAMES, featurize


def score_message(message: dict, model, meta: dict) -> dict:
    """Return {'status': 'scored'|'rejected', 'row': ..., 'dead_letter': ...}."""
    start = time.perf_counter()
    raw = message.get("raw") if isinstance(message, dict) else None
    try:
        if not isinstance(raw, dict):
            return _reject(raw, "not_a_record")
        session_id = (raw.get("session_id") or "").strip()
        if not session_id:
            return _reject(raw, "missing_session_id")

        feats, issues = featurize(raw)
        X = pd.DataFrame([feats], columns=FEATURE_NAMES)
        risk = float(model.predict_proba(X)[0, 1])
        row = {
            "session_id": session_id,
            "risk_score": round(risk, 6),
            "decision": "review" if risk >= meta["threshold"] else "allow",
            "degraded": bool(issues),
            "issues": ";".join(issues),
            "model_version": meta["model_version"],
            "latency_ms": round((time.perf_counter() - start) * 1000, 3),
        }
        dead = {"action": "scored_degraded", "reasons": issues, "raw": raw} if issues else None
        return {"status": "scored", "row": row, "dead_letter": dead}
    except Exception as e:  # last line of defence: one record must not kill the stream
        return _reject(raw, f"unexpected_error:{type(e).__name__}:{e}")


def _reject(raw, reason: str) -> dict:
    return {"status": "rejected", "row": None,
            "dead_letter": {"action": "rejected", "reasons": [reason], "raw": raw}}
