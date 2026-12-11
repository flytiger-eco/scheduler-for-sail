//go:build tools

// Package tools pins build/test-time tool dependencies into go.mod so that
// `go mod vendor` keeps them available in vendor mode (e.g. setup-envtest,
// used by `make test-e2e` to download the envtest control-plane binaries).
package tools

import (
	_ "sigs.k8s.io/controller-runtime/tools/setup-envtest"
)