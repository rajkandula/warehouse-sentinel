.PHONY: help install seed audit serve test doctor docker deploy clean

help:
	@grep -E '^[a-z-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "};{printf "  \033[36m%-12s\033[0m %s\n",$$1,$$2}'

install:  ## create the venv and install everything
	python3 -m venv .venv && .venv/bin/pip install -q -U pip && .venv/bin/pip install -q -e ".[cloud,dev]"

seed:  ## generate the demo warehouse with planted defects
	.venv/bin/python scripts/seed_demo_data.py --out ./data --scale 1

doctor:  ## verify Gemini credentials and model access
	.venv/bin/sentinel doctor

audit:  ## run an audit over the demo warehouse
	.venv/bin/sentinel audit ./data -v

serve:  ## start the API and dashboard on :8080
	.venv/bin/python -m sentinel.api

test:  ## run the test suite
	.venv/bin/pytest -q

docker:  ## build the container image
	docker build -t warehouse-sentinel:local .

deploy:  ## deploy to Cloud Run
	./deploy/deploy_cloudrun.sh

clean:
	rm -rf sentinel.db sentinel.db-wal sentinel.db-shm .pytest_cache __pycache__
