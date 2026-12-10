#!/bin/sh
# keeper.sh: a single instance (flock), otherwise cron spawns copies into a fork bomb.
cd "$(dirname "$0")" || exit 1
exec 9>/tmp/strata-switch-keeper.lock
flock -n 9 || exit 0
while :; do
  if ! pgrep -f "$PWD/switch-linux.py" >/dev/null 2>&1; then
    setsid nohup ./run-switch.sh >> switch.out.log 2>&1 &
  fi
  sleep 10
done