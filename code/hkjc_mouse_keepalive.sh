#!/bin/bash
# HKJC mouse keepalive — inject random mouse move into bet_executor's xvfb display.
# Boss msg 2148/2155: HTTP fetch keepalive does NOT prevent HKJC logout; need real mouse interaction.
# Cron: every 10 minutes per boss msg 2158.
set -uo pipefail

LOG=/home/claude-user/.claude/logs/hkjc_mouse_keepalive.log
mkdir -p "$(dirname "$LOG")"

# Auto-detect xvfb display + Xauthority from running Xvfb process.
XVFB_LINE=$(ps -eo args | awk '/^Xvfb :/' | head -1)
if [ -z "$XVFB_LINE" ]; then
    echo "$(date -Is) NO_XVFB — bet executor not running, skip" >> "$LOG"
    exit 0
fi
DISPLAY_NUM=$(echo "$XVFB_LINE" | awk '{print $2}')
XAUTH=$(echo "$XVFB_LINE" | grep -oE -- '-auth [^ ]+' | awk '{print $2}')
if [ -z "$DISPLAY_NUM" ] || [ -z "$XAUTH" ]; then
    echo "$(date -Is) PARSE_FAIL display=$DISPLAY_NUM auth=$XAUTH" >> "$LOG"
    exit 0
fi

# Random target coordinates within 1920x1080 viewport (avoid edges)
X=$(( (RANDOM % 1700) + 100 ))
Y=$(( (RANDOM % 900) + 90 ))

# Get current mouse position for logging
CUR=$(sudo -n DISPLAY=$DISPLAY_NUM XAUTHORITY=$XAUTH xdotool getmouselocation 2>&1 || echo "ERR")

# Random short walk: 3-4 hops with small delays
sudo -n DISPLAY=$DISPLAY_NUM XAUTHORITY=$XAUTH xdotool mousemove $X $Y 2>>"$LOG"
sleep 0.4
X2=$((X + (RANDOM % 200) - 100))
Y2=$((Y + (RANDOM % 100) - 50))
sudo -n DISPLAY=$DISPLAY_NUM XAUTHORITY=$XAUTH xdotool mousemove $X2 $Y2 2>>"$LOG"
sleep 0.3
X3=$((X2 + (RANDOM % 150) - 75))
Y3=$((Y2 + (RANDOM % 80) - 40))
sudo -n DISPLAY=$DISPLAY_NUM XAUTHORITY=$XAUTH xdotool mousemove $X3 $Y3 2>>"$LOG"

echo "$(date -Is) MOVED display=$DISPLAY_NUM from=$CUR to=$X3,$Y3" >> "$LOG"
