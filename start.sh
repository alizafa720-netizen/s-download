#!/bin/sh
# Start optional PO-token provider (if POT_SERVER_CMD is set), wait briefly
# for it to answer /ping, then start the backend. Backend always starts,
# even if the PO-token provider is absent or dies.
if [ -n "$POT_SERVER_CMD" ]; then
  echo "Starting PO-token provider: $POT_SERVER_CMD"
  sh -c "$POT_SERVER_CMD" &
  POT_PID=$!
  i=0
  while [ $i -lt 20 ]; do
    if python3 -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('${POT_BASE_URL:-http://127.0.0.1:4416}/ping', timeout=1).status==200 else 1)" 2>/dev/null; then
      echo "PO-token provider is up"
      break
    fi
    i=$((i+1))
    sleep 0.5
  done
  if [ $i -ge 20 ]; then
    echo "WARNING: PO-token provider did not answer /ping; backend starting without it"
  fi
else
  echo "POT_SERVER_CMD not set; backend starting without PO-token provider"
fi
exec python3 server.py
