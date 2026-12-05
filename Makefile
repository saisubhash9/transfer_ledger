# make test      unit + integration tests for both services (Testcontainers)
# make up        build images and start everything in Docker
# make demo      the relay crash demo (apps on the host)
# make chaos     the correctness run: load + faults + reconciliation  (resets the stack)
# make bench     the latency run: row locks vs SERIALIZABLE           (resets the stack)
# make monitor   Prometheus on :9090 and Grafana on :3000
# make down      stop everything and delete the data

COMPOSE := docker compose --profile apps

.PHONY: test jars images up demo chaos bench monitor readme down

test:
	cd ledger-service && ./mvnw -B verify
	cd statement-service && ./mvnw -B verify

jars:
	cd ledger-service && ./mvnw -q -B -DskipTests package
	cd statement-service && ./mvnw -q -B -DskipTests package

images: jars
	$(COMPOSE) build

up: images
	$(COMPOSE) up -d --wait

demo:
	scripts/relay-crash-demo.sh

chaos: images
	python3 bench/run_chaos.py

bench: images
	python3 bench/run_latency.py

monitor:
	$(COMPOSE) --profile observability up -d
	@echo "Grafana: http://localhost:3000   Prometheus: http://localhost:9090"

readme:
	python3 bench/render_readme.py

down:
	$(COMPOSE) --profile tools --profile observability down -v
