#!/usr/bin/env bash
# Launch the TCP file server (listens on 0.0.0.0:65432).
# Set USE_TEMP_DIR=1 to serve each connection from a throwaway temp directory.
set -euo pipefail
cd "$(dirname "$0")"
exec python3 server/server.py
