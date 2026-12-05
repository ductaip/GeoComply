# Session risk scoring — train once, score a stream

## How to run

Built and tested with **Python 3.11** (installed for you by `make setup` via
[uv](https://docs.astral.sh/uv/)), on Ubuntu 24.04.

**Prerequisites:** `make`, and `curl` or `wget` (to download uv). Nothing else —
no Python, no Docker, no services. On a bare Ubuntu/Debian:

```sh
apt-get update && apt-get install -y make curl git
```

**Commands, in order, from a fresh checkout:**

```sh
git clone <this repo> && cd <repo>
make setup     # installs uv into ./.tools, then Python 3.11 + pinned deps from uv.lock (~1 min)
make test      # unit tests: parsers, the 8 broken stream records, reject path, parity, fail-fast
make run       # replays data/stream_sessions.csv through the scorer in ~60 s
make inspect   # summary of out/: counts, quarantined/rejected records, latency, top risks
```

`make run REPLAY_SPEED=0` replays as fast as possible (~15 s). The model is
already committed in `models/`; `make train` (optional, ~1 min) rebuilds it and
`reports/cv_report.md`.

**Configuration** (environment variables, defaults shown):

| var | default | meaning |
|---|---|---|
| `BROKER` | `local` | in-process bounded queue (the only implemented broker) |
| `INPUT_PATH` | `data/stream_sessions.csv` | stream to replay |
| `MODEL_DIR` | `models` | `model.joblib` + `model_meta.json` |
| `OUT_DIR` | `out` | output directory |
| `REPLAY_SECONDS` | `60` | squeeze the stream's 60-day event_ts span into this many seconds |
| `REPLAY_SPEED` | unset | explicit speed factor; overrides `REPLAY_SECONDS`; `0` = unthrottled |
| `QUEUE_MAXSIZE` | `1000` | queue capacity; producer blocks when full (back-pressure) |
| `TRAIN_PATH` | `data/sessions_train.csv` | used by `make train` |

**What you should see:** `make run` logs one warning per degraded record and ends
with `done {...}`; then `make inspect` prints:

```
scores.csv         rows=4430  unique session_id=4430
decisions          {'allow': 4192, 'review': 238}
degraded (scored)  8  -> quarantine.jsonl lines=8
rejected (no score) dead_letter.jsonl lines=0
received=4430 scored=4430 rejected=0 duplicates=0
score_ms           {'p50': 2.776, 'p95': 5.323, 'p99': 7.261, 'max': 16.346}
queue_wait_ms      {'p50': 0.121, 'p95': 1.262, 'p99': 4.0, 'max': 13.405}
throughput         70.4 records/s over 62.954 s (replay speed 86322.1x), max queue depth 1/1000

Quarantined (scored, degraded):
  h_001175  ['bad_timestamp']
  h_003290  ['bad_payload_json']
  h_002317  ['bad_number:handshake_ms']
  h_001300  ['bad_number:handshake_ms']
  h_000748  ['bad_payload_json']
  h_000386  ['bad_number:retry_count']
  h_003196  ['bad_number:retry_count']
  h_004034  ['bad_timestamp']
Dead letter (rejected): none

Top 10 risk:
session_id  risk_score decision  degraded
  h_001765    1.000000   review     False
  h_001175    1.000000   review      True
  h_002008    1.000000   review     False
  h_000391    1.000000   review     False
  h_003180    1.000000   review     False
  h_002582    1.000000   review     False
  h_004038    1.000000   review     False
  h_002482    1.000000   review     False
  h_001359    0.999999   review     False
  h_003623    0.999999   review     False
```

(From the clean-run in [docs/CLEAN_RUN.md](docs/CLEAN_RUN.md); timings vary by machine.)

Outputs in `out/`: `scores.csv` (session_id, risk_score, decision, degraded,
issues, model_version, score_ms), `quarantine.jsonl` (scored but degraded,
with reasons), `dead_letter.jsonl` (rejected, not scored), `metrics.json`.
If the model artifact is missing or its sha256 does not match, `make run`
exits with code 2 and a `FATAL:` message instead of scoring.
