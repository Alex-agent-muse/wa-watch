#!/bin/bash
# start/stop/status wrapper for `wa watch` daemon
cd "$(dirname "$0")" || exit 1
mkdir -p data
PID_FILE="data/watch.pid"
case "$1" in
  start)
    if [ -f "$PID_FILE" ] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
      echo "already running (pid $(cat "$PID_FILE"))"; exit 0
    fi
    nohup node wa.js watch >> data/wa.log 2>&1 &
    echo $! > "$PID_FILE"
    echo "started (pid $!), log: $(pwd)/data/wa.log"
    ;;
  stop)
    if [ -f "$PID_FILE" ] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
      kill "$(cat "$PID_FILE")" && echo "stopped"
    else
      echo "not running"
    fi
    rm -f "$PID_FILE"
    ;;
  status)
    if [ -f "$PID_FILE" ] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
      echo "watch running (pid $(cat "$PID_FILE"))"
    else
      echo "watch not running"
    fi
    node wa.js status
    ;;
  *)
    echo "usage: $0 {start|stop|status}"; exit 1
    ;;
esac
