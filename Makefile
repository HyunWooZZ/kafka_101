K3D_VERSION := v5.9.0
DUCKDB_VERSION := v2.0.1
ARCH := $(if $(filter aarch64 arm64,$(shell uname -m)),arm64,amd64)
SUDO := $(if $(filter 0,$(shell id -u)),,sudo)

# Downloads try again for about a minute when a host has a bad moment (CI met
# a 503), and a download that still fails ends the recipe, also in a pipe.
CURL := curl --retry 6 --retry-all-errors
SHELL := bash
.SHELLFLAGS := -o pipefail -c

.PHONY: tools up down status stop schema-registry lakehouse connect flink flink-sql monitoring security cruise-control tiered-storage dr zones duckdb build hooks

## tools: install k3d if missing, and the DuckDB CLI into bin/ for Act 3
## (kubectl comes with the dev container)
tools: bin/duckdb
	@command -v k3d >/dev/null || { mkdir -p bin \
	  && $(CURL) -sSfL -o bin/k3d https://github.com/k3d-io/k3d/releases/download/$(K3D_VERSION)/k3d-linux-$(ARCH) \
	  && $(SUDO) install -m 755 bin/k3d /usr/local/bin/k3d; }

bin/duckdb:
	mkdir -p bin
	$(CURL) -sSfL https://github.com/duckdb/duckdb/releases/download/$(DUCKDB_VERSION)/duckdb-cli-linux-$(ARCH).tar.gz | tar xz -C bin duckdb

## up: create the k3s cluster and start Kafka (takes a few minutes the first time)
up: tools
	scripts/cluster.sh up

## down: delete the cluster and all its data
down:
	scripts/cluster.sh down

## status: show the Kafka pods
status:
	scripts/cluster.sh status

## stop: stop one optional component and free its memory: make stop c=flink
stop:
	scripts/cluster.sh stop $(c)

## schema-registry: start Schema Registry (Act 2 levels start it on their own)
schema-registry:
	scripts/cluster.sh start schema-registry

## lakehouse: start RustFS and Lakekeeper (Act 3 levels start them on their own)
lakehouse:
	scripts/cluster.sh start lakehouse

## connect: build and start Kafka Connect with the Iceberg sink and Debezium
connect:
	scripts/cluster.sh start connect

## flink: build and start Flink with its SQL Gateway (Act 4 levels start it on their own)
flink:
	scripts/cluster.sh start flink

## flink-sql: open the Flink SQL client, connected to the lab's SQL Gateway
flink-sql:
	kubectl -n kafka exec -it deploy/flink-jobmanager -c sql-gateway -- bin/sql-client.sh gateway --endpoint localhost:8083

## monitoring: start Extra Metrics, Prometheus, and Grafana (Act 5 levels start them on their own)
monitoring:
	scripts/cluster.sh start monitoring

## security: turn on SASL/SCRAM, ACLs, and KafkaUser resources (restarts the brokers once)
security:
	scripts/cluster.sh start security

## cruise-control: start Cruise Control for KafkaRebalance (restarts the brokers once)
cruise-control:
	scripts/cluster.sh start cruise-control

## tiered-storage: give the brokers tiered storage in RustFS (restarts the brokers once)
tiered-storage:
	scripts/cluster.sh start tiered-storage

## dr: start the disaster recovery cluster on localhost:30192
dr:
	scripts/cluster.sh start dr

## zones: start the three-zone cluster (L4) on localhost:30292
zones:
	scripts/cluster.sh start zones

## duckdb: open DuckDB with the lab's Iceberg catalog attached as "lake"
duckdb: bin/duckdb
	bin/duckdb -init scripts/lake.sql

## build: build the quest and loggen binaries into bin/, and the Java programs
## (this also downloads their dependencies, so the first quest starts fast)
build:
	go build -o bin/quest ./cmd/quest
	go build -o bin/loggen ./cmd/loggen
	./gradlew --quiet installDist

## hooks: check commit messages and gofmt/vet before each commit (for maintainers; optional)
hooks:
	git config core.hooksPath scripts/hooks
	@echo "Hooks installed. Undo with: git config --unset core.hooksPath"
