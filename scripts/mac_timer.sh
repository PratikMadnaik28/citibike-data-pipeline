#!/bin/bash
# Backup timer: collect a snapshot every 15 minutes while this Mac is awake.
#
#   bash scripts/mac_timer.sh start
#   bash scripts/mac_timer.sh status
#   bash scripts/mac_timer.sh stop
set -euo pipefail

NAME="com.citibike.pipeline"
PROJECT="$(cd "$(dirname "$0")/.." && pwd)"
PYTHON="$PROJECT/.venv/bin/python"
PLIST="$HOME/Library/LaunchAgents/$NAME.plist"
LOG="$HOME/Library/Logs/citibike-pipeline.log"
DOMAIN="gui/$(id -u)"

stop_timer() {
  if launchctl print "$DOMAIN/$NAME" >/dev/null 2>&1; then
    launchctl bootout "$DOMAIN/$NAME"
    sleep 2
  fi
  rm -f "$PLIST"
}

case "${1:-}" in
  start)
    if [ ! -x "$PYTHON" ]; then
      echo "Python not found at $PYTHON"
      exit 1
    fi
    stop_timer
    mkdir -p "$(dirname "$PLIST")" "$(dirname "$LOG")"
    cat > "$PLIST" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>$NAME</string>
  <key>ProgramArguments</key>
  <array>
    <string>$PYTHON</string>
    <string>$PROJECT/src/pipeline.py</string>
  </array>
  <key>WorkingDirectory</key><string>$PROJECT</string>
  <key>StartInterval</key><integer>900</integer>
  <key>RunAtLoad</key><true/>
  <key>StandardOutPath</key><string>$LOG</string>
  <key>StandardErrorPath</key><string>$LOG</string>
</dict>
</plist>
EOF
    launchctl bootstrap "$DOMAIN" "$PLIST"
    echo "Timer is ON: one snapshot now, then every 15 minutes"
    ;;
  status)
    if launchctl print "$DOMAIN/$NAME" >/dev/null 2>&1; then
      echo "Timer is ON"
    else
      echo "Timer is OFF"
    fi
    if [ -f "$LOG" ]; then
      echo "Successful runs in the log: $(grep -c '^status *success' "$LOG" || true)"
      echo "Latest lines:"
      tail -n 9 "$LOG"
    fi
    ;;
  stop)
    stop_timer
    echo "Timer is OFF"
    ;;
  *)
    echo "Usage: bash scripts/mac_timer.sh start|status|stop"
    exit 1
    ;;
esac
