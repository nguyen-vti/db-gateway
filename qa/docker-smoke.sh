#!/usr/bin/env bash
# Run only against a disposable image and volume, not a deployed gateway.
set -euo pipefail
image="${1:?usage: docker-smoke.sh IMAGE ARCH}"
arch="${2:?expected architecture}"
test "$(docker image inspect --format '{{.Os}}/{{.Architecture}} {{.Config.User}}' "$image")" = "linux/$arch 65532:65532"
token=$(openssl rand -hex 32)
secret_key=$(openssl rand -base64 32)
name="dbgw-smoke-$(openssl rand -hex 8)"
volume="$name-data"
cleanup() {
  docker logs "$name" || true
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker volume rm "$volume" >/dev/null 2>&1 || true
}
trap cleanup EXIT
docker volume create "$volume" >/dev/null
docker run -d --name "$name" -e "DB_GATEWAY_ADMIN_TOKEN=$token" -e "DB_GATEWAY_SECRET_KEY=$secret_key" \
  -v "$volume:/data" -p 127.0.0.1::8080 "$image" >/dev/null
base="http://$(docker port "$name" 8080/tcp)"
wait_health() {
  for _ in $(seq 1 30); do
    if curl -fsS --max-time 2 "$base/healthz" 2>/dev/null | jq -e '.status == "ok"' >/dev/null; then
      return 0
    fi
    sleep 1
  done
  echo "Gateway did not become healthy at $base" >&2
  docker inspect --format '{{.State.Status}} exit={{.State.ExitCode}} error={{.State.Error}}' "$name" >&2 || true
  docker port "$name" 8080/tcp >&2 || true
  return 1
}
auth=(-H "Authorization: Bearer $token")
wait_health
test "$(curl -sS -o /dev/null -w '%{http_code}' "$base/api/state")" = 401
curl -fsS "${auth[@]}" "$base/api/state" | jq -e 'has("upstreams") and has("routes")'
curl -fsS "${auth[@]}" "$base/api/analytics?hours=24" | jq -e 'type == "object"'
curl -fsS "$base/" | grep -F '<title>DB Gateway</title>'
curl -fsS "$base/app.js" >/dev/null
# Save a synthetic upstream without probing or making any outbound connection.
curl -fsS "${auth[@]}" -H 'Content-Type: application/json' -X PUT "$base/api/upstreams" \
  -d '{"id":"ci-fixture","name":"CI fixture","kind":"redis","environment":"stg","address":"127.0.0.1:16379","probe":"tcp","password":"synthetic-smoke-secret"}' | jq -e '.ok'
docker restart "$name" >/dev/null
# A dynamically published host port can change when Docker restarts.
previous_base="$base"
base="http://$(docker port "$name" 8080/tcp)"
printf 'Gateway endpoint after restart: %s -> %s\n' "$previous_base" "$base"
wait_health
curl -fsS "${auth[@]}" "$base/api/state" | jq -e '(.upstreams | any(.id == "ci-fixture" and .password_stored == true)) and (tostring | contains("synthetic-smoke-secret") | not)'
echo "Docker smoke passed ($arch): non-root image, health, auth, UI, analytics, persistent encrypted credentials in SQLite."
