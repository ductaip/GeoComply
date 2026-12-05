# Clean-run log

Fresh `git clone` into a bare `ubuntu:24.04` container (no Python, no make,
no curl), then the README "How to run" steps, unchanged. Run on 2026-12-05
at commit `8d1c45e`.

```sh
docker run --rm -v "$PWD":/src:ro ubuntu:24.04 bash -ec '
apt-get update -qq && apt-get install -y -qq make curl git   # README prerequisites
git config --global --add safe.directory "*"                 # only because /src is a bind mount owned by another uid
git clone -q /src /work && cd /work
make setup && make test && make run && make inspect'
```

Attempt 1 failed before reaching the repo: git refused the bind-mounted
`/src` ("dubious ownership"). That is an artefact of cloning from a mount,
not of the repo; attempt 2 added `safe.directory` and passed.

## Full output (attempt 2)

```
+ apt-get update -qq
+ apt-get install -y -qq make curl git
+ git config --global --add safe.directory '*'
+ git clone -q /src /work
+ cd /work
+ git log --oneline -1
+ make setup
8d1c45e Add CI on a bare runner and README How to run
uv not found; installing into /work/.tools
downloading uv 0.13.13 x86_64-unknown-linux-gnu
installing to /work/.tools
  uv
  uvx
everything's installed!
/work/.tools/uv python install 3.11
Downloading cpython-3.11.18-linux-x86_64-gnu (download) (29.4MiB)
 Downloaded cpython-3.11.18-linux-x86_64-gnu (download)
Installed Python 3.11.18 in 6.19s
 + cpython-3.11.18-linux-x86_64-gnu (python3.11)
warning: `/root/.local/bin` is not on your PATH. To use installed Python executables, add the directory to your PATH.
/work/.tools/uv sync --frozen
Using CPython 3.11.18
Creating virtual environment at: .venv
Downloading scikit-learn (12.9MiB)
Downloading pygments (1.2MiB)
Downloading numpy (16.0MiB)
Downloading pandas (12.5MiB)
Downloading scipy (33.7MiB)
 Downloaded pygments
 Downloaded pandas
 Downloaded scikit-learn
 Downloaded numpy
 Downloaded scipy
Prepared 14 packages in 13.91s
Installed 14 packages in 244ms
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
 + scikit-learn==1.6.1
 + scipy==1.17.1
 + threadpoolctl==3.8.0
 + tzdata==2026.6
+ make test
/work/.tools/uv run --frozen pytest -q
........................................                                 [100%]
40 passed in 36.37s
+ tail -3
+ make run
2026-12-05 11:54:02,781 scorer INFO progress {'received': 4000, 'scored': 4000, 'degraded': 8, 'rejected': 0, 'duplicates': 0} queue_depth=0
2026-12-05 11:54:09,160 producer INFO producer done: 4430 records published
2026-12-05 11:54:09,165 scorer INFO done {"received": 4430, "scored": 4430, "degraded": 8, "rejected": 0, "duplicates": 0, "wall_seconds": 62.954, "throughput_per_s": 70.4, "score_ms": {"p50": 2.776, "p95": 5.323, "p99": 7.261, "max": 16.346}, "queue_wait_ms": {"p50": 0.121, "p95": 1.262, "p99": 4.0, "max": 13.405}, "max_queue_depth": 1, "queue_capacity": 1000, "replay_speed": 86322.1, "model_version": "dbe854b9b596"}
+ make inspect
/work/.tools/uv run --frozen python -m geo_risk.inspect_out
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
CLEAN_RUN_OK
+ echo CLEAN_RUN_OK
```
