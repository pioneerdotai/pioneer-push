#!/bin/bash
set -euo pipefail
umask 077
: "${KEY:?Missing KEY}" "${HOST:?Missing HOST}" "${PORT:?Missing PORT}"
: "${USERNAME:?Missing USERNAME}" "${EXPO_ACCESS_TOKEN:?Missing EXPO_ACCESS_TOKEN}"
[[ $GITHUB_SHA =~ ^[0-9a-f]{40}$ && $PORT =~ ^[0-9]+$ ]]
token=${EXPO_ACCESS_TOKEN%$'\n'}
[[ -n "$token" && "$token" != *[[:space:]]* ]]
unset EXPO_ACCESS_TOKEN
dir=$(mktemp -d)
trap 'unlink "$dir/key"; unlink "$dir/known_hosts"; rmdir "$dir"' EXIT
printf '%s\n' "$KEY" > "$dir/key"
unset KEY
printf '%s\n' 'pioneer-push-production ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIFM7982zwehpiP4mlo1VOKB3JKtaCyUPvJKkAwSEqffL' > "$dir/known_hosts"
sha256sum -c image.tar.gz.sha256
read -r digest _ < image.tar.gz.sha256
# Only the image is uploaded as a build artifact. The token travels over stdin.
{
  printf '%s\n' "$GITHUB_SHA" "$digest" "$token"
  cat image.tar.gz
} | ssh -T -i "$dir/key" -p "$PORT" -o BatchMode=yes -o IdentitiesOnly=yes \
    -o StrictHostKeyChecking=yes -o HostKeyAlias=pioneer-push-production \
    -o UserKnownHostsFile="$dir/known_hosts" -o ConnectTimeout=15 -o ServerAliveInterval=15 \
    "$USERNAME@$HOST" sudo -n /opt/pioneer-push/deploy.sh
