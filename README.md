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

<!-- INSPECT_OUTPUT -->

Outputs in `out/`: `scores.csv` (session_id, risk_score, decision, degraded,
issues, model_version, score_ms), `quarantine.jsonl` (scored but degraded,
with reasons), `dead_letter.jsonl` (rejected, not scored), `metrics.json`.
If the model artifact is missing or its sha256 does not match, `make run`
exits with code 2 and a `FATAL:` message instead of scoring.
