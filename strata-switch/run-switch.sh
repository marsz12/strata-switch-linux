#!/bin/sh
# start the switch supervisor (stdlib python3), paths relative to the script
cd "$(dirname "$0")" || exit 1
exec python3 "$PWD/switch-linux.py"
