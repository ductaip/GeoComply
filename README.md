# Session risk scoring — train once, score a stream

[![ci](https://github.com/ductaip/GeoComply/actions/workflows/ci.yml/badge.svg)](https://github.com/ductaip/GeoComply/actions/workflows/ci.yml)

**TL;DR**
- A logistic regression on features engineered from the four raw columns (`sensor_payload`, `granted_permissions`, `client_ua`, `event_ts`), evaluated with CV grouped by account because every stream account is new.
- A streaming scorer that replays `stream_sessions.csv` through a bounded queue, scores the 8 malformed records as `degraded` instead of dropping them, and refuses to start if the model's sha256 does not match.
- `make setup && make run && make inspect` on a machine with only `make` + `curl`; CI runs the same steps on a bare runner.
- Finding 1: 90.2% of positives (583/646) sit in 6 "ring" accounts. Overall AP 0.906 is mostly those accounts; on ordinary accounts AP is 0.111.
- Optional Redis Streams mode (`make demo-crash`): kill a worker mid-batch and nothing is lost or duplicated. CI checks this.
- Finding 2: `noise_a` and the UA version identify the account, so they only look useful under random CV. Both are excluded.

## How I approached it

1. I looked at the data before modelling. The stream accounts are all new, `noise_a` and the UA version identify accounts, 6 accounts hold 90.2% of the positives, and the stream has 8 broken records. These findings set the evaluation and the failure policy.
2. I built the shared `featurize()` first, then grouped CV with ring / non-ring reporting, then the local pipeline, then tests, CI and a clean-machine run.
3. I added the Redis mode only after the required path ran end to end on a clean machine.
4. With AI assistance, I reviewed my own pipeline and fixed two liveness bugs (producer failure, poison messages), each with a test.
5. Final pass: every number in this README was checked against outputs printed by the repo, and I spot-checked the key ones myself.

---

## How to run

Built and tested with **Python 3.11** (installed for you by `make setup` via
[uv](https://docs.astral.sh/uv/)) on Ubuntu 24.04.

**Prerequisites:** `make`, and `curl` or `wget` (to download uv). No Python,
Docker or services needed. On a bare Ubuntu/Debian:

```sh
apt-get update && apt-get install -y make curl git
```

**From a fresh checkout, in order:**

```sh
git clone https://github.com/ductaip/GeoComply.git && cd GeoComply
make setup     # uv into ./.tools, then Python 3.11 + pinned deps from uv.lock (~1 min)
make test      # 43 tests (2 Redis tests skip without Redis): parsers, 8 broken records, reject path, parity, fail-fast
make run       # replays data/stream_sessions.csv through the scorer (~65 s by default)
make inspect   # summary of out/: counts, quarantined/rejected records, latency, top risks
```

`make run REPLAY_SPEED=0` replays unthrottled (9–13 s in my runs). The model
is committed in `models/`; `make train` (optional, ~35 s on my machine) rebuilds it
and `reports/cv_report.md`.

**What you should see** — `make run` logs one `degraded` warning per malformed
record and ends with `done {...}`; `make inspect` then prints
(from [docs/CLEAN_RUN.md](docs/CLEAN_RUN.md), a fresh clone in a bare `ubuntu:24.04` container):

```
scores.csv         rows=4430  unique session_id=4430
decisions          {'allow': 4192, 'review': 238}
degraded (scored)  8  -> quarantine.jsonl lines=8
rejected (no score) dead_letter.jsonl lines=0
received=4430 scored=4430 rejected=0 duplicates=0
score_ms           {'p50': 2.65, 'p95': 5.927, 'p99': 8.521, 'max': 14.919}
queue_wait_ms      {'p50': 0.143, 'p95': 0.302, 'p99': 0.537, 'max': 5.769}
throughput         68.4 records/s over 64.764 s (replay speed 86322.1x), max queue depth 1/1000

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

Outputs in `out/`:

| file | content |
|---|---|
| `scores.csv` | `session_id, risk_score, decision, degraded, issues, model_version, score_ms` — one row per scored session |
| `quarantine.jsonl` | sessions that were scored but degraded: raw record + reasons |
| `dead_letter.jsonl` | sessions rejected and not scored: raw record + reason |
| `metrics.json` | counts, `score_ms` and `queue_wait_ms` percentiles, throughput, max queue depth |

**Optional: Redis Streams mode** (needs Docker with compose v2; this step is
not covered by the no-Docker prerequisites above):

```sh
make run-redis    # Redis + 1 producer + 2 scorer workers, results exported to out/, then inspect
make demo-crash   # SIGKILL scorer-1 mid-batch; scorer-2 claims its unacked messages
make redis-down   # stop and remove the containers
```

**Configuration** (environment variables; defaults in the Makefile):

| var | default | meaning |
|---|---|---|
| `BROKER` | `local` | `make run` uses the in-process queue; Redis mode has its own targets |
| `INPUT_PATH` | `data/stream_sessions.csv` | stream to replay |
| `MODEL_DIR` | `models` | `model.joblib` + `model_meta.json` |
| `OUT_DIR` | `out` | output directory |
| `REPLAY_SECONDS` | `60` | squeeze the stream's 60-day `event_ts` span into this many seconds (~86,000x) |
| `REPLAY_SPEED` | unset | explicit speed factor, overrides `REPLAY_SECONDS`; `0` = unthrottled |
| `QUEUE_MAXSIZE` | `1000` | queue capacity; the producer blocks when it is full |
| `TRAIN_PATH` | `data/sessions_train.csv` | used by `make train` |
| `REDIS_PORT` / `REDIS_URL` | `6379` / `redis://localhost:6379/0` | Redis mode only (host side; containers use `redis://redis:6379/0`) |
| `CLAIM_IDLE_MS` | `5000` | Redis mode: a message unacked this long is claimed by another worker |
| `MAX_DELIVERIES` | `3` | Redis mode: a claimed message delivered more times than this is dead-lettered as poison |
| `CRASH_AFTER` | `300` | `demo-crash`: kill scorer-1 after it has processed this many records |

**Assumptions.**
- Stream accounts are unseen accounts: train has 140 accounts, the stream 40, overlap 0.
- `hour_of_day` is unreliable. It disagrees with the hour of `event_ts` on 96.0% of rows, so the hour comes from `event_ts`.
- The threshold stands for a review budget. I do not know the real cost of a missed case or a false alarm, so I picked a simple rule: precision ≥ 0.80 on out-of-fold scores.

---

## The model

All numbers in this section come from [reports/cv_report.md](reports/cv_report.md), written by `make train`.

### Raw columns → features (`geo_risk/features.py`)

One function, `featurize(record)`, is used by both training and the stream
scorer, and a test checks both paths produce identical vectors and scores.

| raw column | features | why |
|---|---|---|
| `sensor_payload` (JSON) | sensor count, total samples, mean / min variance, mean \|mean\|, one presence bit per sensor (8) | the fewer sensors a session reports, the more often it is suspicious: 1 sensor 23.33% (7/30), 4 sensors 5.54%, 8 sensors 0.39% (1/258) ([report](reports/cv_report.md)). My guess is that emulators and scripts report fewer sensors, but the data only shows the rate |
| `granted_permissions` | count + one bit per permission (10) | a permission set is a fingerprint of how the app is used |
| `client_ua` | which of 3 formats, parse-failed flag, os / channel mismatch vs the columns | 3 formats normalised to one shape; a mismatch would mean a tampered client. The version is parsed but **not** used (below) |
| `event_ts` | hour as sin/cos, weekend flag | cyclic so 23h and 0h are neighbours |
| 11 numeric columns | as-is, median-imputed + missing flags | `handshake_ms`, `sensor_consistency` etc. carry most of the signal |
| 3 categoricals | one-hot over a fixed vocabulary | unseen values get no bit instead of an error |

A damaged field becomes NaN plus an issue code, never an exception. That is
what lets the scorer keep going (see the pipeline section).

### Excluded columns, with evidence

| column | evidence (from the report) | decision |
|---|---|---|
| `account_id` | train 140 accounts, stream 40, overlap 0 | not a feature; it is the CV group |
| `noise_a/b/c` | within-account std of `noise_a` 0.446 vs global 1.786; `noise_*` alone: AP 0.057 under random CV vs 0.045 under group CV (base rate 0.042) | account fingerprint, no signal for new accounts → dropped |
| UA version | 140/140 accounts use exactly one version | account proxy → parsed, not used |
| `hour_of_day` | disagrees with `event_ts` hour on 96.0% of rows | replaced by hour from `event_ts` |

Tests check that changing `noise_*`, `account_id` or `hour_of_day` does not change the feature vector, and that no version feature exists.

### Evaluation: StratifiedGroupKFold(5) by account

Every account in the stream is new to the model. So I split the folds by
account: all sessions of one account are in the same fold. With a random split
the model can learn to recognise accounts, and that is the only reason
`noise_a` looks useful. I also stratify by label, but this **cannot balance
the folds**. Most positives sit in a few large accounts, and one account cannot
be split across folds:

| CV | positives per test fold |
|---|---|
| GroupKFold | [142, 6, 208, 91, 199] |
| StratifiedGroupKFold | [299, 143, 101, 90, 13] |

| fold | positives | AP (LR) |
|---|---|---|
| 1 | 299 | 0.966 |
| 2 | 143 | 0.909 |
| 3 | 101 | 0.856 |
| 4 | 90 | 0.915 |
| 5 | 13 | 0.175 |

The fold with only 13 positives has AP 0.175, while the others are between 0.856 and 0.966. I read this spread as a real result: the score depends on which accounts are in the fold.

### Ablation (each raw column added in turn, LR, out-of-fold)

"Ring" = the 6 accounts with ≥50% positive sessions (583 of 646 positives).

| features | n | AP | AP ring | AP non-ring | ROC-AUC |
|---|---|---|---|---|---|
| numeric + categorical columns only | 21 | 0.869 | 0.977 | 0.056 | 0.976 |
| + sensor_payload | 34 | 0.909 | 0.991 | 0.110 | 0.984 |
| + granted_permissions | 45 | 0.911 | 0.990 | 0.130 | 0.984 |
| + client_ua | 51 | 0.911 | 0.990 | 0.130 | 0.984 |
| + event_ts (= final) | 54 | 0.906 | 0.989 | 0.111 | 0.984 |

- The payload features matter most: AP on non-ring accounts goes from 0.056 to 0.110.
- `client_ua` adds nothing measurable: the UA always agrees with the os/channel columns in this data. The mismatch flags are there for the stream.
- The `event_ts` features lower AP by 0.005 (0.019 on non-ring). I kept them because the drop is much smaller than the difference between folds, and the assignment asks to use the timestamp. I am not sure they help.
- One untuned comparison: HistGradientBoosting AP 0.892 (ring 0.985, non-ring 0.083) vs LR 0.906. I kept LR: it is simpler, easier to explain, and scores a session in under 3 ms at the median.

### Threshold and what it means per segment

Threshold 0.8871 = lowest out-of-fold threshold with precision ≥ 0.80. At that threshold:

| segment | sessions | positives | alerts | TP | precision | recall |
|---|---|---|---|---|---|---|
| all | 15368 | 646 | 691 | 553 | 0.800 | 0.856 |
| ring | 654 | 583 | 561 | 541 | 0.964 | 0.928 |
| non-ring | 14714 | 63 | 130 | 12 | 0.092 | 0.190 |

On the stream it flags 238 of 4430 sessions as `review`.

### Expected performance on unseen accounts

It depends mostly on how much of the new traffic comes from ring-like
accounts:
- **Ring-like accounts:** expect about AP 0.989, precision 0.964 and recall 0.928 at the threshold.
- **Ordinary accounts with occasional suspicious sessions:** expect about AP 0.111 (base rate 0.0043). At the threshold, 9.2% of alerts are correct (precision 0.092) and 19.0% of those positives are caught (recall 0.190).
- **The overall AP 0.906** comes from the training mix (6 ring accounts out of 140). If the stream has a different mix, the number will be different.

### What I am least confident about

- **Non-ring precision 0.092.** On ordinary accounts most alerts are false alarms. There are only 63 positives there, spread over 48 accounts. I think that is too few to learn this group well.
- **Only 54 of 140 accounts have any positive**, and 6 of them hold 90.2% of the positives (583/646). So most of my metrics really depend on about 6 accounts.
- **Label-0 sessions inside ring accounts look like positives:**

  | group | sessions | median handshake_ms | median sensor_consistency |
  |---|---|---|---|
  | ring, label 1 | 583 | 228.2 | 0.152 |
  | ring, label 0 | 71 | 155.6 | 0.352 |
  | non-ring, label 0 | 14651 | 57.8 | 0.860 |

  Maybe these labels are wrong, or maybe the behaviour belongs to the account and not to the session. I cannot tell which from this data.
- **The threshold was chosen on out-of-fold scores that are mostly ring accounts.** It fits the training mix. It may not fit the stream.

---

## The pipeline

```
data/stream_sessions.csv
   │  producer thread: replay in file (= event_ts) order,
   │  sleeping the real gap / speed  (REPLAY_SECONDS / REPLAY_SPEED)
   ▼
LocalBroker  ── bounded queue (QUEUE_MAXSIZE=1000); full ⇒ producer blocks
   │
   ▼
scorer (main thread)                       model_io.load_model() at start:
   ├─ validate: session_id? CSV shape?      file exists, sha256 == meta,
   │     └─ no ─▶ out/dead_letter.jsonl     sklearn version, feature list
   ├─ featurize(raw) → (features, issues)   └─ any mismatch ⇒ exit 2
   ├─ model.predict_proba
   ├─▶ out/scores.csv  (idempotent on session_id)
   ├─▶ out/quarantine.jsonl  if issues (scored, degraded=true)
   └─▶ out/metrics.json + progress log every 500 records
```

**Redis mode** (`geo_risk/redis_mode.py`, same `score_message`):

```
producer ──XADD──▶ stream "sessions" ──XREADGROUP (group "scorers")──▶ scorer-1, scorer-2
                     (waits if group lag > MAX_LAG)                       │ score
                                                                          ├─ HSET out:scores[session_id]   (upsert)
       scorer-2 XAUTOCLAIMs messages idle > CLAIM_IDLE_MS                 ├─ HSET out:quarantine / out:dead_letter
       (left unacked by a dead worker)                                    └─ XACK  (only after the write)
make … export ──▶ out/scores.csv, quarantine.jsonl, dead_letter.jsonl, metrics.json
```

### Why this design

- **A bounded in-process queue as the default, not Kafka or Redis.** The assignment says to assume only a shell, `make` and internet. An in-process queue needs no service, so it runs on any machine, and I could test all of it in the time I had. It still keeps the important parts: the producer and the scorer are separate, a full queue makes the producer wait, I can measure lag as queue depth, and one bad record cannot stop the others.
- **What I gave up in local mode:** if the process crashes, the records in the queue are lost; there is only one consumer; and I cannot replay from an offset. The Redis mode adds these with one extra container. I kept it optional so the main path does not need Docker.
- **The broker sits behind `publish` / `consume`**, so a networked broker can replace it without touching the scorer.
- **Stateless scorer, one session at a time.** Two simple account-history features (`gap_s`, time since the account's previous session; `n_prior`, number of prior sessions) showed no signal (ROC-AUC 0.502 / 0.505, [report](reports/cv_report.md)), so the scorer is stateless. Behavioural account aggregates (e.g. an account's running mean of `handshake_ms` or `sensor_consistency` over its earlier sessions) were not tested; they are the first thing I would try for the weak non-ring segment, and would require per-account state in the stream. Scoring one session at a time keeps latency per session (`score_ms` p50 2.65 ms, p95 5.927 ms in the clean run).

### At 100x volume

- **Transport:** Kafka (or Redis Streams at moderate scale), partitioned by `account_id`, with a consumer group of N scorers.
- **Inference:** micro-batches of `predict_proba` (100–1000 rows) instead of one call per session.
- **Delivery:** at-least-once, acknowledging only after the sink write, with the sink an upsert keyed by `session_id` so redelivery is harmless.
- **Sinks and monitoring:** a database or topic sink instead of CSV, and the dead-letter and quarantine data as their own topics. A schema registry for the input, plus Prometheus metrics and an alert on consumer lag.

### How the model gets into the pipeline

1. **Training:** `make train` fits on all training data and writes `models/model.joblib` and `models/model_meta.json`. The meta file holds `model_sha256`, `train_data_sha256`, `trained_at`, the sklearn version, the feature list, the threshold and the CV metrics. Both files are committed.
2. **Versioning:** `model_version` is `model_sha256[:12]` (`dbe854b9b596`), so the version names the exact bytes being served. Every output row carries it.
3. **At startup:** the scorer recomputes the sha256 and checks the sklearn version and the feature list against `featurize()`. Any mismatch stops it before it scores anything.

### Behaviour under failure

| situation | behaviour | evidence |
|---|---|---|
| Malformed field (truncated JSON ×2, missing `event_ts` ×2, `handshake_ms='N/A'` ×2, `retry_count='-'` ×2) | field → NaN → imputed; scored with `degraded=true`, raw record + reason in `quarantine.jsonl` | the 8 stream records are each tested; 8 lines in the clean run |
| No `session_id`, wrong number of CSV fields, non-record message, any unexpected exception | rejected to `dead_letter.jsonl`, not scored, stream continues | synthetic tests (the real stream has none: 0 lines) |
| Model missing, sha256 mismatch, feature list drift, sklearn mismatch | `FATAL: …` and exit code 2 before scoring | tests in `tests/test_pipeline.py` |
| Consumer slower than the stream | queue fills to `QUEUE_MAXSIZE`, producer blocks; nothing is dropped, memory bounded | back-pressure test; unthrottled run reached depth 999/1000 |
| Producer fails mid-stream (local mode, e.g. the source file becomes unreadable) | the stream is closed in a `finally`, so the scorer drains what it received and stops; outputs cover those records, `metrics.json` has `producer_error`, exit code 1 | `tests/test_pipeline.py::test_producer_failure_mid_stream_ends_run_with_partial_outputs` (hangs without the fix) |
| Scorer crashes mid-stream (local mode) | queued, unscored records are lost and the replay must be rerun | known limitation of the in-process queue |
| Scorer crashes mid-stream (Redis mode) | its unacked messages stay pending; another worker claims them after `CLAIM_IDLE_MS`; the sink is a hash keyed by `session_id`, so a message that was written but not acked is rewritten, not duplicated | `make demo-crash`, asserted in CI: 4430 scored, 0 duplicates, 0 pending, ≥1 claimed |
| Poison message: a record that kills every worker that claims it (Redis mode) | when a claimed message's delivery count exceeds `MAX_DELIVERIES` (default 3), it goes to the dead letter as `max_deliveries_exceeded` and is acked, not scored; counted as `poison` per worker | `tests/test_redis_mode.py::test_poison_message_goes_to_dead_letter_and_is_acked` (real Redis, CI redis job) |

Why I score degraded records instead of dropping them: one broken field does
not make the other fields useless, and the ablation shows that the numeric and
categorical columns alone already reach AP 0.869. Also, a broken payload can be a sign of a
tampered client, so I do not want these sessions to disappear. One of the 8
(`h_001175`, missing timestamp) scores 1.000 and is in the top 10.

### Measured (clean run, `ubuntu:24.04` container, default pacing)

| metric | value |
|---|---|
| records received / scored / degraded / rejected / duplicates | 4430 / 4430 / 8 / 0 / 0 |
| `score_ms` p50 / p95 / p99 / max | 2.65 / 5.927 / 8.521 / 14.919 |
| `queue_wait_ms` p50 / p95 / p99 / max | 0.143 / 0.302 / 0.537 / 5.769 |
| wall time / throughput | 64.764 s / 68.4 records/s (throughput is limited by the paced replay, not the scorer) |

Unthrottled (`REPLAY_SPEED=0`, my machine, one run) the scorer handled 397.5 records/s in 11.146 s, and the queue reached depth 999/1000.

Redis mode, `make demo-crash` (CI run [47518596290](https://github.com/ductaip/GeoComply/actions/runs/47518596290)):
scorer-1 scored 383 sessions and was killed; scorer-2 claimed its 7 unacked messages and scored 4047.
That gives 4430 scored, 0 duplicates, 0 pending. On my machine the claimed count was 9, 3 and 7 over three runs.
Scores after the crash are identical to local mode: CI compares all 4430 sessions by `session_id` (max |risk_score difference| 0.0, tolerance 1e-9; `decision` and `degraded` equal).

---

## Before production

- **Drift monitoring:** PSI per feature and the score distribution, plus the rates of degraded and dead-letter records and consumer lag, with alerts.
- **Delayed labels:** when labels arrive, measure the model again on real traffic (split ring / non-ring) and retrain only through a reviewed process.
- **Model registry and rollout:** register each model with its sha256 and metrics, run it in shadow mode first, then canary, then full traffic.
- **Threshold by cost and segment:** set the threshold from the real cost of misses and false alarms, per segment, and have operations approve it.
- **Behavioural account aggregates** for the weak non-ring group (e.g. an account's running mean of `handshake_ms`); this needs per-account state in the stream.
- **Durable broker and real sink:** Kafka or Redis with persistence, and an idempotent database sink keyed by `session_id` instead of CSV files.
- **Data protection:** limit who can read device data and set a retention period for raw payloads in quarantine and dead letter.
- **Load test** at the expected peak volume, including slow consumers and broker restarts.

## Use of AI tools

I used Claude (in Claude Code) for most of the code, the tests and the first
draft of this README, working from a plan I developed with an AI assistant and adjusted as results came in. I set the requirements and
made the main decisions: split folds by account, drop `noise_*` and the UA
version after seeing the numbers, report ring and non-ring separately, score
degraded records instead of dropping them, use a local queue by default with
Redis as an option, and keep the threshold while stating the non-ring weakness
openly. After an AI-assisted review of the pipeline, I had two liveness bugs fixed (producer failure and poison messages), each with a test. One rule I gave was that every number
in this README must be printed by code in the repo; before submitting, each
number was checked against those outputs. I reviewed the diffs and can explain every part of the
code.
