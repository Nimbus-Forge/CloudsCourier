#!/usr/bin/env bash
# Starts Clouds Courier on a normal Linux server (not Colab).
set -e
cd "$(dirname "$0")"
[ -d venv ] && source venv/bin/activate
set -a; source .env; set +a
mkdir -p data
export RCLONE_CONFIG="$PWD/data/rclone.conf" STATE_FILE="$PWD/data/state.json" INDEX_DB="$PWD/data/index.db" LOG_FILE="$PWD/data/bot.log"
# first start: create rclone.conf from the RCLONE_CONF_B64 value in .env
if [ -n "$RCLONE_CONF_B64" ] && [ ! -f "$RCLONE_CONFIG" ]; then
  echo "$RCLONE_CONF_B64" | base64 -d > "$RCLONE_CONFIG"
fi
exec python3 bot.py
