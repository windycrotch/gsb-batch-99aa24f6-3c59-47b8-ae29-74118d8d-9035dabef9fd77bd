STEAMPIPE_INSTALL_DIR ?= ~/.steampipe
BUILD_TAGS = netgo

.PHONY: install test acceptance bench race-cancel inventory-test

install:
	go build -o $(STEAMPIPE_INSTALL_DIR)/plugins/hub.steampipe.io/plugins/turbot/ibm@latest/steampipe-plugin-ibm.plugin -tags "${BUILD_TAGS}" *.go

# Run all unit + acceptance tests (local fake IBM endpoint, no credentials).
test:
	go test ./ibm/... -count=1

inventory-test:
	go test ./ibm/inventory/ -count=1 -v

# Headline multi-region acceptance scenarios (A1-A8), verbose.
acceptance:
	go test ./ibm/... -count=1 -v \
		-run 'TestMultiRegion|TestServiceInstanceCatalogOnce|TestRegionRateLimitRetry|TestCancelDuringConnect|TestClientCacheTypeMismatchRecovery|TestPerformanceSLO'

# P95 benchmark for the 8 regions x 200 resources scale.
bench:
	go test ./ibm/... -bench BenchmarkMultiRegion -benchtime=10x -count=3

# Cancellation/reuse scenario under the race detector, repeated.
race-cancel:
	go test ./ibm/... -run TestCancelDuringConnect -count=10 -race
