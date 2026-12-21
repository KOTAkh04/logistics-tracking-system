#!/usr/bin/env bash
# Run the simulation. Any arguments are passed through, e.g.  ./run.sh --shipments 1000 --producers 8
set -euo pipefail
cd "$(dirname "$0")"
[ -d out ] || ./build.sh
java -cp out com.logistics.Main "$@"
