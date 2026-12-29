#!/bin/bash
set -euo pipefail
host=push.getpioneer.dev
[[ "${RENEWED_LINEAGE:-}" == "/etc/letsencrypt/live/$host" ]] || exit 0
install -m 0600 "$RENEWED_LINEAGE/privkey.pem" "/data/nginx/ssl/$host.key"
install -m 0644 "$RENEWED_LINEAGE/fullchain.pem" "/data/nginx/ssl/$host.crt"
docker exec nginx nginx -t
docker exec nginx nginx -s reload
