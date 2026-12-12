K3D_VERSION := v5.9.0

.PHONY: tools up down status schema-registry build hooks

## tools: install k3d if missing (kubectl comes with the dev container)
tools:
	@command -v k3d >/dev/null || curl -sSfL https://raw.githubusercontent.com/k3d-io/k3d/$(K3D_VERSION)/install.sh | TAG=$(K3D_VERSION) bash

## up: create the k3s cluster and start Kafka (takes a few minutes the first time)
up: tools
	scripts/cluster.sh up

## down: delete the cluster and all its data
down:
	scripts/cluster.sh down

## status: show the Kafka pods
status:
	scripts/cluster.sh status

## schema-registry: start Schema Registry (Act 2 levels start it on their own)
schema-registry:
	scripts/cluster.sh start schema-registry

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
