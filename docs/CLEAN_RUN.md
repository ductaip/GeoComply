# Clean-run log

## Run 2 (final) — 2026-12-05 16:05 UTC, commit `15e66f2`

Fresh `git clone` **from GitHub** into a bare `ubuntu:24.04` container (no
Python, no make, no curl, no git), then the README "How to run" steps, unchanged.
Passed on the first attempt.

```sh
docker run --rm ubuntu:24.04 bash -ec '
apt-get update -qq && apt-get install -y -qq make curl git   # README prerequisites
git clone -q https://github.com/ductaip/GeoComply.git && cd GeoComply
make setup && make test && make run && make inspect'
```

Result: 41 tests passed, 2 skipped (the Redis tests; no Redis in this container),
4430 scored, 8 degraded, 0 rejected, exit 0.

```
+ apt-get update -qq
+ apt-get install -y -qq make curl git
+ git clone -q https://github.com/ductaip/GeoComply.git
+ cd GeoComply
+ git log --oneline -1
15e66f2 README: final reasoning text, Before production, Use of AI tools; exact numbers
+ make setup
uv not found; installing into /GeoComply/.tools
downloading uv 0.13.13 x86_64-unknown-linux-gnu
installing to /GeoComply/.tools
  uv
  uvx
everything's installed!
/GeoComply/.tools/uv python install 3.11
Downloading cpython-3.11.18-linux-x86_64-gnu (download) (29.4MiB)
 Downloaded cpython-3.11.18-linux-x86_64-gnu (download)
Installed Python 3.11.18 in 21.01s
 + cpython-3.11.18-linux-x86_64-gnu (python3.11)
warning: `/root/.local/bin` is not on your PATH. To use installed Python executables, add the directory to your PATH.
/GeoComply/.tools/uv sync --frozen
Using CPython 3.11.18
Creating virtual environment at: .venv
Downloading pandas (12.5MiB)
Downloading pygments (1.2MiB)
Downloading scikit-learn (12.9MiB)
Downloading scipy (33.7MiB)
Downloading numpy (16.0MiB)
 Downloaded pygments
 Downloaded pandas
 Downloaded scikit-learn
 Downloaded numpy
 Downloaded scipy
Prepared 15 packages in 26.97s
Installed 15 packages in 88ms
 + iniconfig==2.3.1
 + joblib==1.5.1
 + numpy==2.2.6
 + packaging==26.4
 + pandas==2.2.3
 + pluggy==1.7.0
 + pygments==2.21.0
 + pytest==8.4.1
 + python-dateutil==4.0.0
 + pytz==2026.6
 + redis==5.2.1
 + scikit-learn==1.6.1
 + scipy==1.17.1
 + threadpoolctl==3.8.0
 + tzdata==2026.6
+ make test
/GeoComply/.tools/uv run --frozen pytest -q
.........................................ss                              [100%]
41 passed, 2 skipped in 18.68s
+ make run
+ tail -3
+ make inspect
2026-12-05 16:08:17,803 scorer INFO progress {'received': 4000, 'scored': 4000, 'degraded': 8, 'rejected': 0, 'duplicates': 0} queue_depth=0
2026-12-05 16:08:23,598 producer INFO producer stopped: 4430 records published
2026-12-05 16:08:23,603 scorer INFO done {"received": 4430, "scored": 4430, "degraded": 8, "rejected": 0, "duplicates": 0, "wall_seconds": 64.764, "throughput_per_s": 68.4, "score_ms": {"p50": 2.65, "p95": 5.927, "p99": 8.521, "max": 14.919}, "queue_wait_ms": {"p50": 0.143, "p95": 0.302, "p99": 0.537, "max": 5.769}, "max_queue_depth": 1, "queue_capacity": 1000, "replay_speed": 86322.1, "model_version": "dbe854b9b596", "producer_error": null}
/GeoComply/.tools/uv run --frozen python -m geo_risk.inspect_out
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
CLEAN_RUN_OK
+ echo CLEAN_RUN_OK
```

## Run 1 — 2026-12-05, commit `8d1c45e`

Clone of the local repo through a read-only bind mount (before the GitHub
remote was used). Attempt 1 failed before reaching the repo: git refused the
bind-mounted `/src` ("dubious ownership"), an artefact of the mount; attempt 2
added `safe.directory` and passed: 40 tests, 4430 scored, 8 degraded, 0 rejected.
