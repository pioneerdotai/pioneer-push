#!/bin/bash
set -euo pipefail
umask 077
cd /opt/pioneer-push
host=push.getpioneer.dev
conf=${NGINX_CONF_DIR:?}/pioneer-push-https.conf
cert=/etc/letsencrypt/live/$host
if [[ -e "$conf" ]]; then exit 0; fi
if [[ "$(dig +short A "$host")" != "${PUSH_SERVER_IPV4:?}" || -n "$(dig +short AAAA "$host")" ]]; then
  echo "Waiting for DNS for $host"
  exit 0
fi
if [[ ! -f "$cert/fullchain.pem" ]]; then
  if [[ -e last-acme && $(( $(date +%s) - $(stat -c %Y last-acme) )) -lt 21600 ]]; then exit 0; fi
  touch last-acme
  certbot certonly --non-interactive --webroot -w /data/www/html --cert-name "$host" -d "$host"
fi
[[ -f current && -s /etc/pioneer-push/expo_access_token ]] || exit 0
RENEWED_LINEAGE="$cert" ./renew.sh
install -m 0644 push-https.conf "$conf"
if ! docker exec nginx nginx -t; then
  rm -f "$conf"
  exit 1
fi
docker exec nginx nginx -s reload
