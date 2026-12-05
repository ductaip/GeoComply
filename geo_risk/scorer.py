"""Score one message; never raise.

Policy for bad records ("score when you can, quarantine when you can't"):
- degraded -> scored + quarantine.jsonl: a damaged field (truncated JSON,
  empty/bad timestamp, text in a numeric column) becomes NaN, is imputed like
  any missing value, and the session is scored with degraded=true. Dropping it
  would hide exactly the sessions most likely to be tampered with. The raw
  record and reasons go to quarantine.jsonl for review.
- rejected -> dead_letter.jsonl, NOT scored: no session_id, a CSV row with the
  wrong number of fields, or any unexpected error. There is no trustworthy key
  (or no trustworthy row) to write a score against.
"""

from __future__ import annotations

import time

import pandas as pd

from geo_risk.features import FEATURE_NAMES, featurize


def score_message(message: dict, model, meta: dict) -> dict:
    """Return {'status': 'scored'|'rejected', 'row', 'reasons', 'raw'}.

    status 'scored' with non-empty reasons means degraded (quarantine);
    status 'rejected' means dead letter.
    """
    start = time.perf_counter()
    raw = message.get("raw") if isinstance(message, dict) else None
    try:
        reason = _reject_reason(raw)
        if reason:
            return _reject(raw, reason)

        feats, issues = featurize(raw)
        X = pd.DataFrame([feats], columns=FEATURE_NAMES)
        risk = float(model.predict_proba(X)[0, 1])
        row = {
            "session_id": raw["session_id"].strip(),
            "risk_score": round(risk, 6),
            "decision": "review" if risk >= meta["threshold"] else "allow",
            "degraded": bool(issues),
            "issues": ";".join(issues),
            "model_version": meta["model_version"],
            "score_ms": round((time.perf_counter() - start) * 1000, 3),
        }
        return {"status": "scored", "row": row, "reasons": issues, "raw": raw}
    except Exception as e:  # last line of defence: one record must not kill the stream
        return _reject(raw, f"unexpected_error:{type(e).__name__}:{e}")


def _reject_reason(raw) -> str | None:
    if not isinstance(raw, dict):
        return "not_a_record"
    # csv.DictReader puts surplus fields under key None and fills missing
    # fields with None: either way the columns cannot be trusted.
    if None in raw or any(v is None for v in raw.values()):
        return "malformed_csv_row"
    if not (raw.get("session_id") or "").strip():
        return "missing_session_id"
    return None


def _reject(raw, reason: str) -> dict:
    if isinstance(raw, dict) and None in raw:  # make it JSON-serialisable
        raw = {**{k: v for k, v in raw.items() if k is not None}, "_extra_fields": raw[None]}
    return {"status": "rejected", "row": None, "reasons": [reason], "raw": raw}
