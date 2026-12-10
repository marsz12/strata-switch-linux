#!/bin/sh
# disable keeper and the supervisor (together with its components) — for emergency strata
DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
crontab -l 2>/dev/null | grep -v 'keeper.sh' | crontab -
pkill -f "$DIR/switch-linux.py" || true
sleep 2
if pgrep -f "$DIR/switch-linux.py" >/dev/null; then echo "switch IS STILL ALIVE"; else echo "switch stopped, keeper disabled"; fi
