#!/bin/sh
# Disposable project and database. No notifications are submitted.
set -eu
export POSTGRES_PASSWORD=$(openssl rand -hex 24)
export PUSH_CHALLENGE_KEY=$(openssl rand -base64 32 | tr '+/' '-_' | tr -d '=')
export EXPO_PROJECT_ID=$(python3 -c 'import uuid; print(uuid.uuid4())')
export EXPO_ACCESS_TOKEN=not-a-real-token PUSH_PORT=${SMOKE_PORT:-19899}
export COMPOSE_PROJECT_NAME="push-smoke-$EXPO_PROJECT_ID"
export PUSH_IMAGE="pioneer-push:$COMPOSE_PROJECT_NAME"
docker compose config -q
unset PUSH_TRUSTED_PROXY
docker compose build push </dev/null
trap 'docker compose down -v && docker image rm "$PUSH_IMAGE"' EXIT
docker compose up -d --wait --wait-timeout 90 || { docker compose logs --tail=20 push; exit 1; }
docker compose ps
curl -fsS http://127.0.0.1:$PUSH_PORT/health/ready
curl -fsS http://127.0.0.1:$PUSH_PORT/metrics | head
docker compose exec -T push pioneer-push health </dev/null
docker compose exec -T push pioneer-push migrate </dev/null
test "$(curl -so /dev/null -w '%{http_code}' http://127.0.0.1:$PUSH_PORT/v1/devices/me)" = "401"
docker compose exec -T push pioneer-push pause </dev/null
curl -fsS http://127.0.0.1:$PUSH_PORT/metrics | grep -q '^pioneer_push_paused 1$'
docker compose exec -T push pioneer-push resume </dev/null
docker compose restart push
docker compose up -d --wait --wait-timeout 45
curl -fsS http://127.0.0.1:$PUSH_PORT/health/ready
echo "Compose smoke OK"
if [ -n "${PUBLISH_IMAGE:-}" ]; then
  docker image tag "$PUSH_IMAGE" "$PUBLISH_IMAGE"
  docker image save --output image.tar "$PUBLISH_IMAGE"
  gzip -1 image.tar
  sha256sum image.tar.gz > image.tar.gz.sha256
fi
