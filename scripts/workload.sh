#!/usr/bin/env bash
set -euo pipefail

go test ./... -run '^$' -bench BenchmarkLocalizedReplacement -benchmem -count 3
