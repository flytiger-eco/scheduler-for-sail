#!/bin/bash
# Strip non-Go dev/tooling files that upstream modules ship and `go mod vendor`
# copies into vendor/. They are not needed to build this Go project but can
# trigger component/license scans — e.g. go.opentelemetry.io/otel ships a Python
# requirements.txt declaring codespell (GPL-2.0). Run after `go mod vendor`.
set -euo pipefail
cd "$(dirname "$0")/.."

find vendor -type f \( \
  -name 'requirements.txt' -o \
  -name '.codespellrc' -o \
  -name '.codespellignore' \
\) -print -delete