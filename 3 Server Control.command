#!/bin/bash
# Status, start, stop, restart and logs for the server and the ChatGPT tunnel, which run in the background.
# Closing this window doesn't stop them.
cd "$(dirname "$0")" || exit 1
exec service/control.sh menu
