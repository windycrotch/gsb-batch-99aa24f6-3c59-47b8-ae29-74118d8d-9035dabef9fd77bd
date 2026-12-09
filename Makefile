.PHONY: all build test lint run clean docker-build docker-run benchmark drill-load drill-shutdown drill-signal

GO_SOURCES := $(shell find . -type f -name '*.go')
VERSION := $(shell git describe --tags 2>/dev/null || echo "v0.0.1")

all: build

build: $(GO_SOURCES)
	@echo "Building application..."
	@go build -ldflags "-X main.version=$(VERSION)" -o bin/qps-counter ./cmd/server

test:
	@echo "Running tests..."
	@go test -race -coverprofile=coverage.out -covermode=atomic ./...

lint:
	@echo "Running linters..."
	@golangci-lint run

run: build
	@echo "Starting service..."
	@./bin/qps-counter -config=./config/config.yaml

clean:
	@echo "Cleaning build artifacts..."
	@rm -rf bin/ coverage.out

docker-build:
	@echo "Building Docker image..."
	@docker-compose build

docker-run:
	@echo "Starting services..."
	@docker-compose up -d

benchmark:
	@wrk -t4 -c100 -d30s --latency http://localhost:8080

# 200 并发性能预算压测（/collect P95<=20ms P99<=50ms，/qps P95<=10ms，计数偏差<=2%）
drill-load:
	@bash scripts/run_load_drill.sh

# 停机排空与限流开关演练（跨平台，真实 TCP 监听的进程内演练）
drill-shutdown:
	@bash scripts/run_shutdown_drill.sh

# 真实进程 SIGTERM 停机演练（仅 Linux/macOS，Windows 请用 drill-shutdown）
drill-signal:
	@bash scripts/run_signal_drill.sh

migrate-config:
	@echo "Updating config schema..."
	@cp config/config.yaml config/config.yaml.bak
	@jq --arg version $(VERSION) '.version = $$version' config/config.yaml > tmp && mv tmp config/config.yaml

release: test lint
	@echo "Creating release $(VERSION)"
	@git tag $(VERSION)
	@git push origin $(VERSION)