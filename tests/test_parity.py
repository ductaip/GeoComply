"""Train/serve parity: the same record must give the same feature vector and
the same score whether it goes through the training path (CSV -> build_matrix)
or the serving path (broker message -> score_message)."""

import numpy as np
import pandas as pd

from geo_risk.features import FEATURE_NAMES, featurize
from geo_risk.model_io import load_model
from geo_risk.producer import read_rows
from geo_risk.scorer import score_message
from geo_risk.train import build_matrix, load_records


def test_train_and_serve_paths_give_identical_vectors_and_scores():
    model, meta = load_model("models")
    records = load_records("data/stream_sessions.csv")[:300]
    served = read_rows("data/stream_sessions.csv")[:300]
    X_train_path = build_matrix(records)
    X_serve_path = pd.DataFrame([featurize(r)[0] for r in served], columns=FEATURE_NAMES)
    pd.testing.assert_frame_equal(X_train_path, X_serve_path)

    batch = model.predict_proba(X_train_path)[:, 1]
    one_by_one = [score_message({"raw": r}, model, meta)["row"]["risk_score"] for r in served]
    np.testing.assert_allclose(np.round(batch, 6), one_by_one)


def test_parity_holds_on_degraded_records():
    broken = [r for r in load_records("data/stream_sessions.csv") if featurize(r)[1]]
    assert len(broken) == 8
    a = build_matrix(broken)
    b = pd.DataFrame([featurize(dict(r))[0] for r in broken], columns=FEATURE_NAMES)
    pd.testing.assert_frame_equal(a, b)
