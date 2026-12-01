#!/bin/sh
# Stand-in child for exits the real agent-worker binary will not produce on demand.
# The supervisor appends worker/metrics arguments; this script only looks at E2E_CHILD_MODE.
if [ "$1" = "metrics" ]; then
  sleep 120
  exit 0
fi
mode=${E2E_CHILD_MODE:-exit1}
case "$mode" in
exit3) exit 3 ;;
exit127) exit 127 ;;
exit2)
  sleep 6
  exit 2
  ;;
backoff)
  n=0
  if [ -f "$E2E_COUNT_FILE" ]; then
    n=$(cat "$E2E_COUNT_FILE")
  fi
  echo $((n + 1)) >"$E2E_COUNT_FILE"
  if [ "$n" -eq 0 ]; then
    sleep 6
    exit 1
  fi
  sleep 0.2
  exit 1
  ;;
sleep) sleep 60 ;;
env)
  if [ -n "$E2E_ENV_FILE" ]; then
    env >"$E2E_ENV_FILE"
  fi
  sleep 30
  exit 0
  ;;
*) exit 1 ;;
esac
