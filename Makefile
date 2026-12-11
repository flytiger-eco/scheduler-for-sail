KUBE_VERSION ?= v1.37.3
IMAGE ?= scheduler-for-sail:latest
GO ?= go
GOFLAGS ?= -mod=vendor

.PHONY: build
build:
	CGO_ENABLED=0 go build $(GOFLAGS) -o bin/kube-scheduler ./cmd/scheduler

.PHONY: test
test:
	go test $(GOFLAGS) ./pkg/...

ENVTEST_K8S_VERSION ?= 1.37.x
ENVTEST_BIN_DIR ?= /tmp/envtest

.PHONY: test-e2e
test-e2e: build
	KUBEBUILDER_ASSETS="$$($(GO) run $(GOFLAGS) sigs.k8s.io/controller-runtime/tools/setup-envtest use $(ENVTEST_K8S_VERSION) --bin-dir $(ENVTEST_BIN_DIR) -p path)" \
		go test $(GOFLAGS) ./test/e2e/... -timeout 10m

.PHONY: vet
vet:
	go vet $(GOFLAGS) ./...

.PHONY: deps
deps:
	./hack/download-deps.sh $(KUBE_VERSION)

.PHONY: vendor
vendor:
	go mod tidy
	go mod vendor
	./hack/strip-vendor-dev.sh

.PHONY: docker
docker:
	docker build -t $(IMAGE) .

.PHONY: clean
clean:
	rm -rf bin