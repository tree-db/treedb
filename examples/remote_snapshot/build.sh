#!/bin/sh
set -eu
cd "$(dirname "$0")"
out=$1
mkdir -p "$out"
go run . "$out/db"
GOOS=js GOARCH=wasm go build -trimpath -ldflags="-s -w" -o "$out/app.wasm" .
cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" ../treedb_browser/opfs.js worker.js cache.js "$out/"
