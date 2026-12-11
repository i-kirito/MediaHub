#!/bin/sh
set -eu

# Local extension: metadata broker and the separately mounted plugin-data dir.
# Ownership of config/data, external DB checks, bind address and privilege drop
# are handled by the byte-identical official entrypoint below.
if [ "$(id -u)" = '0' ]; then
    mkdir -p /workspace/app/data /workspace/public /workspace/static /workspace/templates
    chown embyuser:embyuser /workspace/app/data /workspace/public /workspace/static /workspace/templates
    python3 /workspace/overlay/media_stat.py &
    broker_pid=$!
    attempt=0
    until [ -S /run/ep-media-stat.sock ]; do
        kill -0 "$broker_pid"
        attempt=$((attempt + 1))
        [ "$attempt" -lt 10 ]
        sleep 1
    done
fi

exec /bin/sh /opt/ep-official-entrypoint.sh "$@"
