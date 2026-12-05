# Only a shell, make and internet are assumed. `make setup` installs uv into
# ./.tools (not system-wide), and uv downloads the pinned Python 3.11 itself.
SHELL := /bin/bash
UV_DIR := $(CURDIR)/.tools
UV := $(shell command -v uv 2>/dev/null || echo $(UV_DIR)/uv)
PY := $(UV) run --frozen python

export BROKER ?= local
export INPUT_PATH ?= data/stream_sessions.csv
export TRAIN_PATH ?= data/sessions_train.csv
export MODEL_DIR ?= models
export OUT_DIR ?= out
export REPLAY_SECONDS ?= 60

export REDIS_PORT ?= 6379
export REDIS_URL ?= redis://localhost:$(REDIS_PORT)/0
export CRASH_AFTER ?= 20
COMPOSE := docker compose

.PHONY: setup test train run inspect clean run-redis demo-crash redis-down

setup: ## install uv (if missing), Python 3.11 and locked deps
	@if [ ! -x "$(UV)" ]; then \
	  echo "uv not found; installing into $(UV_DIR)"; \
	  if command -v curl >/dev/null; then fetch="curl -LsSf"; \
	  elif command -v wget >/dev/null; then fetch="wget -qO-"; \
	  else echo "need curl or wget to download uv (see README prerequisites)"; exit 1; fi; \
	  $$fetch https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=$(UV_DIR) UV_NO_MODIFY_PATH=1 sh; \
	fi
	$(UV) python install 3.11
	$(UV) sync --frozen

test:
	$(UV) run --frozen pytest -q

train: ## optional: rebuild models/ and reports/cv_report.md (model is already committed)
	$(PY) -m geo_risk.train

run: ## replay the stream in ~REPLAY_SECONDS (fast: make run REPLAY_SPEED=0)
	$(PY) -m geo_risk.run

inspect: ## summarise out/ (top risks, degraded/DLQ counts, latency)
	$(PY) -m geo_risk.inspect_out

# ---- BROKER=redis (needs Docker with compose v2; not used by CI's main job) ----
redis-up: # build the image, start a fresh Redis
	$(COMPOSE) build
	$(COMPOSE) up -d --wait redis
	$(COMPOSE) exec -T redis redis-cli FLUSHDB

run-redis: redis-up ## producer + 2 scorer workers on Redis Streams, then export to out/
	$(COMPOSE) up -d producer scorer-1 scorer-2
	$(COMPOSE) wait scorer-1 scorer-2
	$(PY) -m geo_risk.redis_mode export
	$(PY) -m geo_risk.inspect_out

demo-crash: redis-up ## SIGKILL scorer-1 mid-stream; scorer-2 must claim its pending messages
	$(COMPOSE) up -d producer scorer-1 scorer-2
	sleep $(CRASH_AFTER)
	$(COMPOSE) kill -s SIGKILL scorer-1
	@echo ">>> scorer-1 killed after $(CRASH_AFTER)s; waiting for scorer-2 to drain the stream"
	$(COMPOSE) wait scorer-2
	$(COMPOSE) logs scorer-2 | grep -E "claimed|exiting" || true
	$(PY) -m geo_risk.redis_mode export
	$(PY) -m geo_risk.inspect_out

redis-down:
	$(COMPOSE) down -v

clean:
	rm -rf $(OUT_DIR) .pytest_cache
