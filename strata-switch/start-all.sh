#!/bin/sh
# enable keeper and the supervisor (paths relative to this script, no hardcoding)
DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
(crontab -l 2>/dev/null | grep -v keeper.sh; echo "* * * * * $DIR/keeper.sh") | crontab -
if ! pgrep -f "$DIR/switch-linux.py" >/dev/null 2>&1; then
  cd "$DIR" && setsid ./run-switch.sh </dev/null >>switch.out.log 2>&1 &
fi
