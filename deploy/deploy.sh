#!/bin/bash
# Forced SSH command for the Pioneer Push deployment key.
set -euo pipefail
umask 077
cd /opt/pioneer-push
exec 9>/run/pioneer-push-deploy.lock
flock -w 60 9
IFS= read -r -t 30 -n 41 revision
IFS= read -r -t 30 -n 65 digest
IFS= read -r -t 30 -n 8193 token
[[ $revision =~ ^[a-f0-9]{40}$ && $digest =~ ^[a-f0-9]{64}$ ]]
[[ -n "$token" && "${#token}" -le 8192 && "$token" != *[[:space:]]* ]]
archive=$(mktemp ./incoming.XXXXXXXX)
secret=/etc/pioneer-push/expo_access_token
stage=$(mktemp -d /etc/pioneer-push/.deploy.XXXXXXXX)
cleanup() {
  unlink "$archive"
  for f in "$stage"/{next,previous}; do
    if [[ -e "$f" ]]; then unlink "$f"; fi
  done
  rmdir "$stage"
}
trap cleanup EXIT
printf '%s' "$token" > "$stage/next"
unset token
chown root:65532 "$stage/next"
chmod 0440 "$stage/next"
timeout 360 head -c 134217729 > "$archive"
[[ $(stat -c %s "$archive") -le 134217728 ]]
echo "$digest  $archive" | sha256sum --check -
docker image load --input "$archive"
export PUSH_IMAGE="ghcr.io/pioneerdotai/pioneer-push:$revision"
docker image inspect "$PUSH_IMAGE" --format '{{.Id}}'
export NGINX_IP
NGINX_IP=$(docker inspect nginx -f '{{(index .NetworkSettings.Networks "pioneer").IPAddress}}')
[[ -n "$NGINX_IP" ]]
compose() {
  docker compose --env-file /etc/pioneer-push/runtime.env -f compose.yaml "$@"
}
start_app() {
  compose up -d --no-deps --pull never --no-build --force-recreate --wait --wait-timeout 90 push &&
    compose exec -T push pioneer-push health </dev/null
}
previous=$(cat current-image 2>/dev/null || true)
compose config -q
compose up -d --pull never --no-build --wait --wait-timeout 90 postgres
compose run --rm --no-deps --pull never -T push migrate </dev/null
cp -p "$secret" "$stage/previous"
mv "$stage/next" "$secret"
if ! start_app; then
  mv "$stage/previous" "$secret"
  if [[ "$previous" =~ ^ghcr\.io/pioneerdotai/pioneer-push:[0-9a-f]{40}$ ]]; then
    echo 'Health check failed. Restoring previous image and configuration.' >&2
    export PUSH_IMAGE="$previous"
    start_app
  else
    compose stop push
  fi
  exit 1
fi
printf '%s\n' "$PUSH_IMAGE" >current-image.new
mv current-image.new current-image
echo "Pioneer Push ready at revision $revision"
