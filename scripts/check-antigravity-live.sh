#!/usr/bin/env bash
set -euo pipefail

: "${ANTIGRAVITY_KEYRING_B64:?Provision the Antigravity Actions secret before running live CI}"
: "${UNIVERSAL_LIVE_DIR:?Install the pinned Antigravity runtime and set UNIVERSAL_LIVE_DIR}"
: "${DBUS_SESSION_BUS_ADDRESS:?Run this script with dbus-run-session}"

keyring_dir=$(mktemp -d)
trap 'rm -rf "$keyring_dir"' EXIT
export XDG_DATA_HOME="$keyring_dir/data"
export XDG_RUNTIME_DIR="$keyring_dir/run"
mkdir -m 700 "$XDG_DATA_HOME" "$XDG_RUNTIME_DIR"
unset GNOME_KEYRING_CONTROL
printf '\n' | gnome-keyring-daemon --unlock --components=secrets \
  --control-directory "$keyring_dir/control" >/dev/null
/usr/bin/python3 scripts/antigravity-ci-auth.py restore
unset ANTIGRAVITY_KEYRING_B64

export UNIVERSAL_LIVE_ANTIGRAVITY=1
go test -json . -run '^TestLiveAntigravity$' -count=1 -timeout=4m | tee "$keyring_dir/results.json"
/usr/bin/python3 - "$keyring_dir/results.json" <<'PY'
import json
import sys

with open(sys.argv[1]) as results:
    actions = [event['Action'] for line in results
               if (event := json.loads(line)).get('Test') == 'TestLiveAntigravity']
if 'run' not in actions or 'pass' not in actions or 'skip' in actions:
    raise SystemExit('TestLiveAntigravity must execute and pass; a skipped or missing test is a failure')
print('Verified that TestLiveAntigravity executed and passed.')
PY
