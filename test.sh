#!/usr/bin/env bash
# Build, then run the self-contained test suite. Exit code is non-zero if any test fails.
set -euo pipefail
cd "$(dirname "$0")"
./build.sh
java -cp out com.logistics.AllTests
