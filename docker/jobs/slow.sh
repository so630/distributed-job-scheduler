#!/bin/sh
# prints one line a second for 20 seconds, long enough for logs -f, cancel, migrate or killing its worker
i=1
while [ "$i" -le 20 ]; do echo "tick $i"; i=$((i + 1)); sleep 1; done
