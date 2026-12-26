#!/bin/sh
# Runs a command on the X display of xvfb-run with a window manager, which maximizing needs,
# and never on the real screen: a Wayland desktop would otherwise win over that display.
#   xvfb-run -a with-desktop.sh <command> [arguments]
unset WAYLAND_DISPLAY
export QT_QPA_PLATFORM=xcb
${WINDOW_MANAGER:-openbox} >/dev/null 2>&1 &
manager=$!
sleep 2
"$@"
code=$?
kill "$manager" 2>/dev/null
exit $code
