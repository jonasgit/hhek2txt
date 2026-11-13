#!/bin/sh
# Cross-compile hhek2txt on Linux into a 32-bit Windows executable.
# 32-bit is required: the Access/Jet ODBC/OLE DB driver is only
# available to 32-bit processes.
set -eu

cd "$(dirname "$0")"

OUT=${OUT:-hhek2txt.exe}

GOOS=windows GOARCH=386 CGO_ENABLED=0 \
	go build -trimpath -ldflags="-s -w" -o "$OUT" .

echo "Built $OUT"
file "$OUT" 2>/dev/null || true
