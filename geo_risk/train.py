"""Train the session-risk model and write the evaluation report.

Run: `make train` (or `python -m geo_risk.train`).
Outputs: models/model.joblib, models/model_meta.json, reports/cv_report.md.

Evaluation is StratifiedGroupKFold grouped by account_id, because the stream
contains only accounts never seen in training. Random K-fold would let the
model recognise accounts instead of behaviour; plain GroupKFold leaves some
folds with ~10 positives (see the fold table in the report).
"""

from __future__ import annotations

import csv
import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
import sklearn
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, precision_recall_curve, roc_auc_score
from sklearn.model_selection import GroupKFold, StratifiedGroupKFold, StratifiedKFold
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from geo_risk.features import FEATURE_NAMES, SENSORS, featurize, parse_payload, parse_ts, parse_ua

SEED = 42
N_SPLITS = 5
RING_POS_RATE = 0.5      # an account with >=50% positive sessions is a "ring" account
TARGET_PRECISION = 0.80  # alert policy: lowest threshold whose OOF precision >= this

# Cumulative ablation: each step adds the features derived from one raw column.
ABLATION = [
    ("numeric + categorical columns only", ("num_", "cat_")),
    ("+ sensor_payload", ("pl_",)),
    ("+ granted_permissions", ("perm_",)),
    ("+ client_ua", ("ua_",)),
    ("+ event_ts (= final)", ("ts_",)),
]


def load_records(path: str | Path) -> list[dict]:
    """Read rows as dicts of raw strings - the same shape the stream delivers."""
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def build_matrix(records: list[dict]) -> pd.DataFrame:
    return pd.DataFrame([featurize(r)[0] for r in records], columns=FEATURE_NAMES)


def make_lr() -> Pipeline:
    """The production model: impute (+missing flags), scale, balanced LR. Not tuned."""
    return Pipeline([
        ("impute", SimpleImputer(strategy="median", add_indicator=True, keep_empty_features=True)),
        ("scale", StandardScaler()),
        ("clf", LogisticRegression(class_weight="balanced", max_iter=2000)),
    ])


def make_hgb() -> HistGradientBoostingClassifier:
    """One untuned comparison point; handles NaN natively."""
    return HistGradientBoostingClassifier(random_state=SEED)


def oof_scores(make_model, X, y, groups, cv) -> np.ndarray:
    """Out-of-fold probabilities: each row scored by a model that never saw its fold."""
    oof = np.zeros(len(y))
    for tr, te in cv.split(X, y, groups):
        model = make_model().fit(X.iloc[tr], y[tr])
        oof[te] = model.predict_proba(X.iloc[te])[:, 1]
    return oof


def per_fold_ap(oof, y, groups, cv, X) -> list[float]:
    return [average_precision_score(y[te], oof[te]) for _, te in cv.split(X, y, groups)]


def sgkf() -> StratifiedGroupKFold:
    return StratifiedGroupKFold(n_splits=N_SPLITS, shuffle=True, random_state=SEED)


def ring_accounts(y: np.ndarray, groups: np.ndarray) -> set[str]:
    rate = pd.Series(y).groupby(groups).mean()
    return set(rate[rate >= RING_POS_RATE].index)


def choose_threshold(y, scores) -> dict:
    """Lowest threshold reaching TARGET_PRECISION on OOF scores (alert budget proxy)."""
    prec, rec, thr = precision_recall_curve(y, scores)
    ok = np.where(prec[:-1] >= TARGET_PRECISION)[0]
    i = ok[0]
    t = float(thr[i])
    return {"threshold": t, "target_precision": TARGET_PRECISION,
            "oof_precision": float(prec[i]), "oof_recall": float(rec[i]),
            "oof_alert_rate": float((scores >= t).mean())}


# ---------------------------------------------------------------- evidence
def evidence_for_exclusions(records, y, groups, stream_records) -> list[str]:
    """Measure, not assert, why noise_*, UA version, account_id, hour_of_day are dropped."""
    lines = ["## Why some columns are excluded", ""]
    df = pd.DataFrame(records)

    train_acc, stream_acc = set(groups), {r["account_id"] for r in stream_records}
    lines.append(f"- account_id: train has {len(train_acc)} accounts, stream has "
                 f"{len(stream_acc)}, overlap = {len(train_acc & stream_acc)}. "
                 "An account-level feature cannot transfer, so CV groups by account.")

    noise = df[["noise_a", "noise_b", "noise_c"]].astype(float)
    within = noise["noise_a"].groupby(groups).std().mean()
    lines.append(f"- noise_a: mean within-account std {within:.3f} vs global std "
                 f"{noise['noise_a'].std():.3f} -> it identifies the account.")
    skf = StratifiedKFold(N_SPLITS, shuffle=True, random_state=SEED)
    ap_rand = average_precision_score(y, oof_scores(make_lr, noise, y, None, skf))
    ap_group = average_precision_score(y, oof_scores(make_lr, noise, y, groups, sgkf()))
    lines.append(f"- noise_a/b/c alone: AP {ap_rand:.3f} under random stratified CV vs "
                 f"{ap_group:.3f} under group CV (base rate {y.mean():.3f}). "
                 "No signal for unseen accounts.")

    ver = pd.Series([parse_ua(r["client_ua"])["version"] for r in records])
    per_acc = ver.groupby(groups).nunique()
    lines.append(f"- UA version: accounts with exactly one version = "
                 f"{(per_acc == 1).sum()}/{len(per_acc)} -> account proxy, not used.")

    ts_hour = pd.Series([parse_ts(r["event_ts"]).hour for r in records])
    mismatch = (ts_hour != df["hour_of_day"].astype(int)).mean()
    lines.append(f"- hour_of_day disagrees with the hour of event_ts on {mismatch:.1%} of "
                 "rows; the hour is derived from event_ts instead.")
    return lines + [""]


def fold_balance_table(X, y, groups) -> list[str]:
    lines = ["## Positives per fold", "", "| CV | positives per test fold |", "|---|---|"]
    for name, cv in [("GroupKFold", GroupKFold(N_SPLITS)), ("StratifiedGroupKFold", sgkf())]:
        counts = [int(y[te].sum()) for _, te in cv.split(X, y, groups)]
        lines.append(f"| {name} | {counts} |")
    return lines + [""]


def ring_negatives_table(records, y, groups, rings) -> list[str]:
    """Do label-0 sessions in ring accounts look like normal label-0 sessions?

    If they look like the positives instead, the ring labels may be noisy or
    the behaviour may be account-level rather than session-level.
    """
    df = pd.DataFrame(records)[["handshake_ms", "sensor_consistency"]].apply(
        pd.to_numeric, errors="coerce")
    is_ring = np.isin(groups, list(rings))
    lines = ["## Label-0 sessions inside ring accounts", "",
             "| group | sessions | median handshake_ms | median sensor_consistency |",
             "|---|---|---|---|"]
    for name, mask in [("ring, label 1", is_ring & (y == 1)), ("ring, label 0", is_ring & (y == 0)),
                       ("non-ring, label 0", ~is_ring & (y == 0))]:
        med = df[mask].median()
        lines.append(f"| {name} | {mask.sum()} | {med['handshake_ms']:.1f} | "
                     f"{med['sensor_consistency']:.3f} |")
    return lines + [""]


def sensor_rate_tables(records, y) -> list[str]:
    """Positive rate by number of reporting sensors and by each sensor's presence.

    Backs the payload features with raw rates: emulated or scripted clients
    tend to report few sensors.
    """
    payloads = [parse_payload(r["sensor_payload"]) or {} for r in records]
    df = pd.DataFrame({"y": y, "n_sensors": [len(p) for p in payloads]})
    lines = ["## Positive rate by sensor_payload content", "",
             "| n_sensors | sessions | positives | positive rate |", "|---|---|---|---|"]
    for n, g in df.groupby("n_sensors"):
        lines.append(f"| {n} | {len(g)} | {int(g.y.sum())} | {g.y.mean():.4f} |")
    lines += ["", "| sensor | rate when present | rate when absent |", "|---|---|---|"]
    for sensor in SENSORS:
        has = np.array([sensor in p for p in payloads])
        lines.append(f"| {sensor} | {y[has].mean():.4f} | {y[~has].mean():.4f} |")
    return lines + [""]


def account_history_check(records, y, groups) -> list[str]:
    """Would per-account history features help? (They would make the worker stateful.)

    Both use only sessions strictly before the current one in the same account,
    as a streaming worker would see them. AUC far from 0.5 in either direction
    means signal.
    """
    df = pd.DataFrame({"acct": groups, "y": y,
                       "ts": pd.to_datetime([r["event_ts"] for r in records], utc=True)})
    df = df.sort_values(["acct", "ts"])
    df["gap_s"] = df.groupby("acct")["ts"].diff().dt.total_seconds()
    df["n_prior"] = df.groupby("acct").cumcount()
    lines = ["## Account-history features (past sessions only)", "",
             "| feature | rows | ROC-AUC |", "|---|---|---|"]
    for col in ["gap_s", "n_prior"]:
        d = df.dropna(subset=[col])
        lines.append(f"| {col} | {len(d)} | {roc_auc_score(d['y'], d[col]):.3f} |")
    return lines + [""]


def split_metrics(y, scores, groups, rings) -> dict:
    is_ring = np.isin(groups, list(rings))
    out = {"ap": average_precision_score(y, scores), "roc_auc": roc_auc_score(y, scores)}
    for name, mask in [("ring", is_ring), ("non_ring", ~is_ring)]:
        out[f"ap_{name}"] = average_precision_score(y[mask], scores[mask])
        out[f"base_rate_{name}"] = float(y[mask].mean())
        out[f"n_pos_{name}"] = int(y[mask].sum())
    return out


def ablation_table(X, y, groups, rings) -> list[str]:
    lines = ["## Ablation (StratifiedGroupKFold, LR)", "",
             "| features | n | AP | AP ring | AP non-ring | ROC-AUC |", "|---|---|---|---|---|---|"]
    prefixes: tuple[str, ...] = ()
    for label, add in ABLATION:
        prefixes += add
        cols = [c for c in FEATURE_NAMES if c.startswith(prefixes)]
        m = split_metrics(y, oof_scores(make_lr, X[cols], y, groups, sgkf()), groups, rings)
        lines.append(f"| {label} | {len(cols)} | {m['ap']:.3f} | {m['ap_ring']:.3f} | "
                     f"{m['ap_non_ring']:.3f} | {m['roc_auc']:.3f} |")
    return lines + [""]


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def threshold_by_segment(y, scores, groups, rings, threshold) -> list[str]:
    """Precision/recall at the chosen threshold, separately for ring and non-ring accounts.

    The global precision target is met mostly by ring accounts, where nearly
    every session is positive; this shows what the same threshold does to the
    sparse positives in ordinary accounts.
    """
    is_ring = np.isin(groups, list(rings))
    lines = ["| segment | sessions | positives | alerts | TP | precision | recall |",
             "|---|---|---|---|---|---|---|"]
    for name, mask in [("all", np.ones_like(is_ring)), ("ring", is_ring), ("non-ring", ~is_ring)]:
        yt, alert = y[mask], scores[mask] >= threshold
        tp = int((alert & (yt == 1)).sum())
        prec = f"{tp / alert.sum():.3f}" if alert.sum() else "n/a (no alerts)"
        rec = f"{tp / yt.sum():.3f}" if yt.sum() else "n/a"
        lines.append(f"| {name} | {mask.sum()} | {int(yt.sum())} | {int(alert.sum())} | {tp} | "
                     f"{prec} | {rec} |")
    return lines


def main() -> None:
    train_path = os.environ.get("TRAIN_PATH", "data/sessions_train.csv")
    stream_path = os.environ.get("INPUT_PATH", "data/stream_sessions.csv")
    model_dir = Path(os.environ.get("MODEL_DIR", "models"))
    report_path = Path(os.environ.get("REPORT_PATH", "reports/cv_report.md"))

    records = load_records(train_path)
    y = np.array([int(r["label"]) for r in records])
    groups = np.array([r["account_id"] for r in records])
    X = build_matrix(records)
    rings = ring_accounts(y, groups)

    report = ["# Cross-validation report", "",
              "Generated by `python -m geo_risk.train`. Every number here is printed by that code.", "",
              f"- rows {len(y)}, positives {int(y.sum())} ({y.mean():.4f}), accounts {len(set(groups))}",
              f"- accounts with >=1 positive: {pd.Series(y).groupby(groups).max().sum()}",
              f"- ring accounts (positive rate >= {RING_POS_RATE}): {len(rings)}, holding "
              f"{int(y[np.isin(groups, list(rings))].sum())}/{int(y.sum())} positives", ""]
    report += evidence_for_exclusions(records, y, groups, load_records(stream_path))
    report += fold_balance_table(X, y, groups)
    report += ring_negatives_table(records, y, groups, rings)
    report += account_history_check(records, y, groups)
    report += sensor_rate_tables(records, y)
    report += ablation_table(X, y, groups, rings)

    lr_oof = oof_scores(make_lr, X, y, groups, sgkf())
    hgb_oof = oof_scores(make_hgb, X, y, groups, sgkf())
    lr_m, hgb_m = (split_metrics(y, s, groups, rings) for s in (lr_oof, hgb_oof))
    folds = per_fold_ap(lr_oof, y, groups, sgkf(), X)
    report += ["## Final model vs one untuned comparison", "",
               "| model | AP | AP ring | AP non-ring | ROC-AUC |", "|---|---|---|---|---|"]
    for name, m in [("LogisticRegression (chosen)", lr_m), ("HistGradientBoosting", hgb_m)]:
        report.append(f"| {name} | {m['ap']:.3f} | {m['ap_ring']:.3f} | "
                      f"{m['ap_non_ring']:.3f} | {m['roc_auc']:.3f} |")
    fold_pos = [int(y[te].sum()) for _, te in sgkf().split(X, y, groups)]
    report += ["", "LR per StratifiedGroupKFold fold (positives cluster in a few big accounts,",
               "so folds cannot be balanced and per-fold AP swings widely):", "",
               "| fold | positives | AP |", "|---|---|---|"]
    report += [f"| {i} | {p} | {a:.3f} |" for i, (p, a) in enumerate(zip(fold_pos, folds), 1)]
    report += ["",
               f"- base rate ring {lr_m['base_rate_ring']:.4f} ({lr_m['n_pos_ring']} pos), "
               f"non-ring {lr_m['base_rate_non_ring']:.4f} ({lr_m['n_pos_non_ring']} pos)", ""]

    thr = choose_threshold(y, lr_oof)
    report += ["## Threshold", "",
               f"- lowest OOF threshold with precision >= {TARGET_PRECISION}: {thr['threshold']:.4f}",
               f"- OOF precision {thr['oof_precision']:.3f}, recall {thr['oof_recall']:.3f}, "
               f"alert rate {thr['oof_alert_rate']:.4f}", "",
               "At this threshold, split by account type (OOF):", ""]
    report += threshold_by_segment(y, lr_oof, groups, rings, thr["threshold"]) + [""]

    model_dir.mkdir(parents=True, exist_ok=True)
    model_path = model_dir / "model.joblib"
    joblib.dump(make_lr().fit(X, y), model_path)
    model_sha = sha256(model_path)
    meta = {
        # Version = content hash, so it identifies the exact bytes being served
        # (a git sha would name the commit before the artifact was committed).
        "model_version": model_sha[:12],
        "trained_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "train_data_sha256": sha256(Path(train_path)),
        "sklearn_version": sklearn.__version__,
        "model_sha256": model_sha,
        "feature_names": FEATURE_NAMES,
        **thr,
        "cv": {"scheme": f"StratifiedGroupKFold({N_SPLITS}) by account_id",
               **{k: round(float(v), 4) for k, v in lr_m.items()},
               "ap_per_fold": [round(float(a), 4) for a in folds]},
    }
    (model_dir / "model_meta.json").write_text(json.dumps(meta, indent=2) + "\n")

    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text("\n".join(report) + "\n")
    print("\n".join(report))
    print(f"wrote {model_path} (sha256 {meta['model_sha256'][:12]}), {report_path}")


if __name__ == "__main__":
    main()
