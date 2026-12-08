#!/usr/bin/env bash
# Cross-compile static zero-CGO taskd binaries for Linux & macOS.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${SCRIPT_DIR}"

TARGETS=(
  "linux/amd64"
  "linux/arm64"
  "darwin/arm64"
  "darwin/amd64"
)

for target in "${TARGETS[@]}"; do
  OS="${target%/*}"
  ARCH="${target#*/}"
  OUT_DIR="bin/${OS}-${ARCH}"
  mkdir -p "${OUT_DIR}"
  echo "[taskd] Building ${OS}/${ARCH}..."
  CGO_ENABLED=0 GOOS="${OS}" GOARCH="${ARCH}" \
    go build -trimpath -ldflags="-s -w" -o "${OUT_DIR}/taskd" ./cmd/taskd
  chmod +x "${OUT_DIR}/taskd"
done

ls -lh bin/*/taskd
