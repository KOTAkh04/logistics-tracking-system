#!/usr/bin/env bash
# Compile main and test sources into ./out  (needs JDK 17 or newer)
set -euo pipefail
cd "$(dirname "$0")"
rm -rf out && mkdir out
javac --release 17 -Xlint:all -d out $(find src/main src/test -name '*.java')
echo "Build OK -> ./out"
