"""Turn one raw session record into a flat numeric feature dict.

`featurize()` is the ONLY feature code in the repo: training calls it on every
row of the CSV, the streaming scorer calls it on every message. Records are
dicts of raw strings (exactly what csv.DictReader yields), so both paths feed
it identical input and cannot drift apart.

Missing values are returned as NaN and imputed inside the sklearn Pipeline,
so a damaged field degrades a session's score instead of crashing the scorer.
Any field that was present but unusable is reported in `issues`, which the
scorer turns into `degraded=true` plus a logged reason.
"""

from __future__ import annotations

import json
import math
import re
from datetime import datetime

NAN = float("nan")

# Numeric columns used as-is. Deliberately excluded (see reports/cv_report.md):
#   noise_a/b/c  - per-account fingerprints; leak identity under random CV and
#                  carry no signal across accounts (group-CV AP = base rate).
#   hour_of_day  - disagrees with event_ts on most rows; hour is derived from
#                  event_ts instead.
NUMERIC_COLS = [
    "handshake_ms", "retry_count", "sensor_consistency", "session_duration_s",
    "scan_duration_ms", "visible_network_count", "battery_level",
    "storage_free_ratio", "ram_used_ratio", "process_count", "step_ratio",
]

# Vocabularies are fixed here (from the training data) so the feature vector
# has the same columns at train and serve time; unseen values just get no
# one-hot bit set.
CATEGORIES = {
    "connection_type": ["cellular", "ethernet", "unknown", "wifi"],
    "os_family": ["os_a", "os_b", "os_c"],
    "app_build_channel": ["beta", "internal", "stable"],
}
SENSORS = ["accel", "baro", "grav", "gyro", "light", "mag", "prox", "rot"]
PERMISSIONS = [
    "accounts", "camera", "contacts", "loc.coarse", "loc.fine", "net.state",
    "phone.state", "sms", "storage.read", "wifi.state",
]

# client_ua arrives in three formats. The version number is parsed but NOT
# used as a feature: every account runs exactly one version, so it is an
# account-id proxy (same leak as noise_a).
UA_PATTERNS = {
    "slash": re.compile(r"^GCApp/(?P<ver>[\d.]+) \((?P<os>\w+); build=(?P<ch>\w+)\)$"),
    "bracket": re.compile(r"^(?P<os>OS_\w+) GCApp v(?P<ver>[\d.]+) \[(?P<ch>\w+)\]$"),
    "dash": re.compile(r"^gcapp-(?P<ver>[\d.]+)-(?P<ch>\w+) (?P<os>\w+)$"),
}


def to_float(raw: str | None) -> tuple[float, bool]:
    """Parse a numeric cell. Returns (value, ok).

    Empty is a legitimate missing value (ok=True). Text such as 'N/A' or '-'
    is a malformed value (ok=False); both become NaN for the imputer.
    """
    if raw is None or str(raw).strip() == "":
        return NAN, True
    try:
        value = float(raw)
    except ValueError:
        return NAN, False
    return (value, True) if math.isfinite(value) else (NAN, False)


def parse_ts(raw: str | None) -> datetime | None:
    """Parse an ISO-8601 UTC timestamp; None if missing or unparseable."""
    if not raw:
        return None
    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None


def time_features(ts: datetime | None) -> dict[str, float]:
    """Hour of day (cyclic) and weekend flag, taken from event_ts.

    Cyclic sin/cos so 23h and 0h are neighbours for a linear model.
    """
    if ts is None:
        return {"ts_hour_sin": NAN, "ts_hour_cos": NAN, "ts_is_weekend": NAN}
    hour = ts.hour + ts.minute / 60
    angle = 2 * math.pi * hour / 24
    return {
        "ts_hour_sin": math.sin(angle),
        "ts_hour_cos": math.cos(angle),
        "ts_is_weekend": float(ts.weekday() >= 5),
    }


def parse_payload(raw: str | None) -> dict | None:
    """Parse sensor_payload JSON; None if truncated/invalid or not an object."""
    try:
        payload = json.loads(raw or "")
    except (json.JSONDecodeError, TypeError):
        return None
    return payload if isinstance(payload, dict) else None


def payload_features(payload: dict | None) -> dict[str, float]:
    """Summarise which sensors reported and how noisy they were.

    Fewer reporting sensors and lower variance both go with suspicious
    sessions (an emulator reports few, flat sensors), so we keep counts,
    presence bits and variance/magnitude summaries rather than raw readings.
    """
    keys = ["pl_n_sensors", "pl_n_total", "pl_var_mean", "pl_var_min", "pl_absmean_mean"]
    keys += [f"pl_has_{s}" for s in SENSORS]
    if payload is None:
        return dict.fromkeys(keys, NAN)

    stats = [v for v in payload.values() if isinstance(v, dict)]
    variances = [float(s["var"]) for s in stats if _is_num(s.get("var"))]
    means = [abs(float(s["mean"])) for s in stats if _is_num(s.get("mean"))]
    counts = [float(s["n"]) for s in stats if _is_num(s.get("n"))]
    feats = {
        "pl_n_sensors": float(len(stats)),
        "pl_n_total": sum(counts),
        "pl_var_mean": _mean(variances),
        "pl_var_min": min(variances) if variances else NAN,
        "pl_absmean_mean": _mean(means),
    }
    feats.update({f"pl_has_{s}": float(s in payload) for s in SENSORS})
    return feats


def permission_features(raw: str | None) -> dict[str, float]:
    """Count plus one bit per known permission (semicolon-separated list)."""
    granted = {p.strip() for p in (raw or "").split(";") if p.strip()}
    feats = {"perm_count": float(len(granted))}
    feats.update({f"perm_{p}": float(p in granted) for p in PERMISSIONS})
    return feats


def parse_ua(raw: str | None) -> dict | None:
    """Normalise client_ua to {'format', 'os', 'channel', 'version'}; None if unknown."""
    text = (raw or "").strip()
    for fmt, pattern in UA_PATTERNS.items():
        m = pattern.match(text)
        if m:
            return {"format": fmt, "os": m["os"].lower(), "channel": m["ch"].lower(),
                    "version": m["ver"]}
    return None


def ua_features(ua: dict | None, os_family: str, channel: str) -> dict[str, float]:
    """UA format and consistency with the os/channel columns.

    In the data the UA always agrees with the columns; a mismatch would mean a
    spoofed or tampered client, so the flags are a defensive signal for the
    stream rather than something the model learns much from today.
    """
    feats = {f"ua_fmt_{f}": NAN if ua is None else float(ua["format"] == f) for f in UA_PATTERNS}
    feats["ua_parse_failed"] = float(ua is None)
    feats["ua_os_mismatch"] = NAN if ua is None else float(ua["os"] != os_family)
    feats["ua_channel_mismatch"] = NAN if ua is None else float(ua["channel"] != channel)
    return feats


def featurize(record: dict) -> tuple[dict[str, float], list[str]]:
    """Map one raw record to (features, issues).

    `issues` lists fields that were present but unusable; empty means clean.
    Never raises on bad field contents.
    """
    feats: dict[str, float] = {}
    issues: list[str] = []

    for col in NUMERIC_COLS:
        value, ok = to_float(record.get(col))
        feats[f"num_{col}"] = value
        if not ok:
            issues.append(f"bad_number:{col}")

    os_family = (record.get("os_family") or "").strip().lower()
    channel = (record.get("app_build_channel") or "").strip().lower()
    for col, vocab in CATEGORIES.items():
        value = (record.get(col) or "").strip().lower()
        feats.update({f"cat_{col}_{v}": float(value == v) for v in vocab})

    ts = parse_ts(record.get("event_ts"))
    if ts is None:
        issues.append("bad_timestamp")
    feats.update(time_features(ts))

    payload = parse_payload(record.get("sensor_payload"))
    if payload is None:
        issues.append("bad_payload_json")
    feats.update(payload_features(payload))

    feats.update(permission_features(record.get("granted_permissions")))

    ua = parse_ua(record.get("client_ua"))
    if ua is None:
        issues.append("unparsed_client_ua")
    feats.update(ua_features(ua, os_family, channel))

    return feats, issues


FEATURE_NAMES = list(featurize({})[0].keys())


def _is_num(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


def _mean(xs: list[float]) -> float:
    return sum(xs) / len(xs) if xs else NAN
