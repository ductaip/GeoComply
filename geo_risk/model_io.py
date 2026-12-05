"""Load the committed model artifact, refusing to start if it cannot be trusted.

A scorer that silently falls back to a default or stale model produces scores
that look valid but are not, which is worse than not running. So every check
here raises ModelLoadError and the entrypoint exits non-zero.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import joblib
import sklearn

from geo_risk.features import FEATURE_NAMES


class ModelLoadError(RuntimeError):
    pass


def load_model(model_dir: str | Path):
    """Return (model, meta) after verifying files, sha256, sklearn version and features."""
    model_dir = Path(model_dir)
    model_path, meta_path = model_dir / "model.joblib", model_dir / "model_meta.json"
    for p in (model_path, meta_path):
        if not p.is_file():
            raise ModelLoadError(f"missing artifact: {p}")

    try:
        meta = json.loads(meta_path.read_text())
    except json.JSONDecodeError as e:
        raise ModelLoadError(f"unreadable {meta_path}: {e}") from e

    digest = hashlib.sha256(model_path.read_bytes()).hexdigest()
    if digest != meta.get("model_sha256"):
        raise ModelLoadError(f"sha256 mismatch for {model_path}: file {digest[:12]}, "
                             f"meta {str(meta.get('model_sha256'))[:12]}")
    if meta.get("sklearn_version") != sklearn.__version__:
        raise ModelLoadError(f"model built with sklearn {meta.get('sklearn_version')}, "
                             f"runtime has {sklearn.__version__}")
    if meta.get("feature_names") != FEATURE_NAMES:
        raise ModelLoadError("feature list in meta differs from geo_risk.features; retrain")

    try:
        model = joblib.load(model_path)
    except Exception as e:  # corrupt pickle can raise almost anything
        raise ModelLoadError(f"cannot unpickle {model_path}: {e}") from e
    return model, meta
