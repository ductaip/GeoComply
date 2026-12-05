import csv
import io
import shutil
import threading
import time

import pytest

from geo_risk.broker import LocalBroker
from geo_risk.model_io import ModelLoadError, load_model
from geo_risk.producer import read_rows, replay
from geo_risk.scorer import score_message

STREAM = "data/stream_sessions.csv"

# The 8 malformed records in the real stream, by failure type.
BROKEN = {
    "h_001175": "bad_timestamp", "h_004034": "bad_timestamp",
    "h_003290": "bad_payload_json", "h_000748": "bad_payload_json",
    "h_002317": "bad_number:handshake_ms", "h_001300": "bad_number:handshake_ms",
    "h_000386": "bad_number:retry_count", "h_003196": "bad_number:retry_count",
}


@pytest.fixture(scope="module")
def model_meta():
    return load_model("models")


@pytest.fixture(scope="module")
def stream_rows():
    return {r["session_id"]: r for r in read_rows(STREAM)}


@pytest.mark.parametrize("session_id,issue", BROKEN.items())
def test_real_broken_records_are_scored_degraded(session_id, issue, stream_rows, model_meta):
    result = score_message({"raw": stream_rows[session_id]}, *model_meta)
    assert result["status"] == "scored"
    assert result["row"]["degraded"] is True
    assert result["reasons"] == [issue]
    assert 0.0 <= result["row"]["risk_score"] <= 1.0


def test_only_the_eight_known_records_are_degraded(stream_rows, model_meta):
    degraded = {sid for sid, r in stream_rows.items()
                if score_message({"raw": r}, *model_meta)["row"]["degraded"]}
    assert degraded == set(BROKEN)


# Reject branch: the real stream has no such record, so prove it on synthetic ones.
def test_missing_session_id_is_rejected(stream_rows, model_meta):
    raw = {**next(iter(stream_rows.values())), "session_id": "  "}
    result = score_message({"raw": raw}, *model_meta)
    assert result["status"] == "rejected" and result["reasons"] == ["missing_session_id"]


@pytest.mark.parametrize("line", ["total garbage", "a,b,c," + "x," * 40])
def test_structurally_broken_csv_line_is_rejected(line, model_meta):
    header = open(STREAM).readline()
    raw = next(csv.DictReader(io.StringIO(header + line + "\n")))
    result = score_message({"raw": raw}, *model_meta)
    assert result["status"] == "rejected" and result["reasons"] == ["malformed_csv_row"]


@pytest.mark.parametrize("message", [None, {}, {"raw": "not a dict"}, {"raw": None}])
def test_non_record_messages_are_rejected_not_raised(message, model_meta):
    assert score_message(message, *model_meta)["status"] == "rejected"


def test_model_exception_is_caught(stream_rows, model_meta):
    class Broken:
        def predict_proba(self, X):
            raise RuntimeError("boom")
    result = score_message({"raw": stream_rows["h_001935"]}, Broken(), model_meta[1])
    assert result["status"] == "rejected" and result["reasons"][0].startswith("unexpected_error")


def test_bounded_queue_applies_backpressure_and_drops_nothing():
    """Producer must block (not drop) when the scorer is slower than the stream."""
    broker = LocalBroker(maxsize=5)
    rows = [{"session_id": f"s{i}"} for i in range(50)]
    t = threading.Thread(target=replay, args=(rows, broker, 0.0))
    t.start()
    time.sleep(0.2)
    assert broker.depth() == 5 and t.is_alive()  # full and producer waiting
    received, max_depth = [], 0
    for msg in broker.consume():
        max_depth = max(max_depth, broker.depth())
        received.append(msg["raw"]["session_id"])
        time.sleep(0.001)
    t.join()
    assert received == [r["session_id"] for r in rows] and max_depth <= 5


@pytest.fixture
def model_copy(tmp_path):
    for name in ("model.joblib", "model_meta.json"):
        shutil.copy(f"models/{name}", tmp_path / name)
    return tmp_path


def test_model_load_fails_on_missing_file(model_copy):
    (model_copy / "model.joblib").unlink()
    with pytest.raises(ModelLoadError, match="missing"):
        load_model(model_copy)


def test_model_load_fails_on_sha_mismatch(model_copy):
    with open(model_copy / "model.joblib", "ab") as f:
        f.write(b"tampered")
    with pytest.raises(ModelLoadError, match="sha256"):
        load_model(model_copy)


def test_model_load_fails_on_feature_list_drift(model_copy):
    meta = (model_copy / "model_meta.json").read_text().replace('"num_handshake_ms"', '"x"')
    (model_copy / "model_meta.json").write_text(meta)
    with pytest.raises(ModelLoadError, match="feature"):
        load_model(model_copy)


def test_run_exits_nonzero_when_model_missing(tmp_path, monkeypatch):
    from geo_risk import run
    monkeypatch.setenv("MODEL_DIR", str(tmp_path))
    monkeypatch.setenv("OUT_DIR", str(tmp_path / "out"))
    assert run.main() == 2


def test_producer_failure_mid_stream_ends_run_with_partial_outputs(tmp_path, monkeypatch):
    """Producer raises after N records: scorer must finish (not hang), score those N,
    record the error in metrics and exit non-zero."""
    import json
    from geo_risk import producer, run

    n_ok = 20
    with open(STREAM) as src, open(tmp_path / "in.csv", "w") as dst:
        dst.writelines(line for _, line in zip(range(51), src))  # header + 50 rows

    real_parse_ts, calls = producer.parse_ts, {"n": 0}

    def failing_parse_ts(raw):
        calls["n"] += 1
        if calls["n"] > n_ok:
            raise OSError("simulated source failure")
        return real_parse_ts(raw)

    monkeypatch.setattr(producer, "parse_ts", failing_parse_ts)
    monkeypatch.setenv("INPUT_PATH", str(tmp_path / "in.csv"))
    monkeypatch.setenv("OUT_DIR", str(tmp_path / "out"))
    monkeypatch.setenv("REPLAY_SPEED", "0")

    result = {}
    t = threading.Thread(target=lambda: result.update(code=run.main()), daemon=True)
    t.start()
    t.join(timeout=30)
    assert not t.is_alive(), "scorer hung after producer failure"

    assert result["code"] == 1
    metrics = json.loads((tmp_path / "out" / "metrics.json").read_text())
    assert metrics["received"] == metrics["scored"] == n_ok
    assert "simulated source failure" in metrics["producer_error"]
    assert len((tmp_path / "out" / "scores.csv").read_text().splitlines()) == n_ok + 1
