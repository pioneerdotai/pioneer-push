#!/bin/bash
set -euo pipefail
umask 077
cd /opt/pioneer-push
exec 9>/run/pioneer-push-update.lock
flock -n 9 || exit 0
repo=pioneerdotai/pioneer-push
api=https://api.github.com/repos/$repo
token=/etc/pioneer-push/expo_access_token
fetch() {
  curl --proto '=https' --proto-redir '=https' --fail --location --silent --show-error \
    --connect-timeout 10 --max-time 90 --retry 2 "$@"
}
compose() {
  docker compose --env-file /etc/pioneer-push/runtime.env -f compose.yaml "$@"
}

# Accept only a successful push to this repository's main branch. The checksum
# is from the Actions job, independent of the public release asset.
run=$(fetch "$api/actions/workflows/check.yml/runs?branch=main&event=push&status=success&per_page=1" |
  jq -r --arg repo "$repo" '.workflow_runs[0] | select(.conclusion=="success" and
    .head_repository.full_name==$repo and .repository.full_name==$repo and
    .repository.id==1516383889 and .path==".github/workflows/check.yml" and
    .head_branch=="main" and .event=="push") | [.id,.run_attempt,.head_sha] | @tsv')
if [[ -z "$run" ]]; then echo "Waiting for successful main build"; exit 0; fi
read -r id attempt sha <<< "$run"
[[ $id =~ ^[0-9]+$ && $attempt =~ ^[0-9]+$ && $sha =~ ^[0-9a-f]{40}$ ]]
export RELEASE="$id-$attempt"
previous=$(cat current 2>/dev/null || true)
if [[ -n "$previous" ]]; then
  [[ "$previous" =~ ^[0-9]+-[0-9]+$ ]]
  if (( id < ${previous%-*} )); then echo "Skipping older run"; exit 0; fi
fi
export NGINX_IP
NGINX_IP=$(docker inspect nginx -f '{{(index .NetworkSettings.Networks "pioneer").IPAddress}}')
[[ -n "$NGINX_IP" ]]
if [[ "$previous" == "$RELEASE" ]] && [[ -s "$token" && -f active ]] &&
   [[ "$(stat -c '%i:%Y' "$token") $NGINX_IP" == "$(cat active)" ]] &&
   grep -qx push <<< "$(compose ps --status running --services)"; then exit 0; fi
dest="releases/$RELEASE"
if [[ ! -f "$dest/verified" ]]; then
  digest=$(fetch "$api/actions/runs/$id/attempts/$attempt/jobs" |
    jq -er --arg sha "$sha" '.jobs[] | select(.head_sha==$sha and .conclusion=="success")
      | .name | capture("^Publish (?<hash>[0-9a-f]{64})$").hash')
  [[ "$digest" =~ ^[0-9a-f]{64}$ ]]
  mkdir -p "$dest"
  file=$(mktemp "$dest/.download.XXXXXX")
  trap 'rm -f -- "$file"' EXIT
  fetch --max-filesize 67108864 -o "$file" "https://github.com/$repo/releases/download/build-$RELEASE/pioneer-push-linux-amd64"
  echo "$digest  $file" | sha256sum --check -
  chmod 0555 "$file"
  mv "$file" "$dest/pioneer-push"
  echo "$sha" >"$dest/verified"
fi
[[ "$(cat "$dest/verified")" == "$sha" ]]
compose up -d --wait --wait-timeout 90 postgres
if [[ ! -f "$dest/migrated" ]]; then
  compose run --rm --no-deps push migrate
  touch "$dest/migrated"
fi
if ! grep -q '[^[:space:]]' "$token"; then
  echo "Build $sha ready. Waiting for Expo credentials."
  exit 0
fi
chgrp 65532 "$token"
chmod 0640 "$token"
if ! compose up -d --no-deps --force-recreate --wait --wait-timeout 75 push; then
  if [[ -n "$previous" && "$previous" != "$RELEASE" ]]; then
    echo "Health check failed, restoring previous container"
    RELEASE="$previous" compose up -d --no-deps --wait --wait-timeout 75 push
  fi
  exit 1
fi
printf '%s\n' "$RELEASE" >current.new
mv current.new current
echo "$(stat -c '%i:%Y' "$token") $NGINX_IP" >active
echo "Running $sha"
