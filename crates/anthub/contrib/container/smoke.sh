#!/bin/sh
set -eu
image=${1:-anthub}
config=$(mktemp)
cid=
trap 'if [ -n "$cid" ]; then docker rm -f "$cid" >/dev/null; fi; rm -f "$config"' EXIT
cat >"$config" <<'EOF'
url = "http://127.0.0.1:4290"
listen = "0.0.0.0:4290"
data = "/data"
database = "sqlite:/data/anthub.db"
accounts = []
EOF
chmod 644 "$config"
cid=$(docker run -d --init --user 1000:1000 --read-only --cap-drop ALL \
    --security-opt no-new-privileges:true --tmpfs /tmp --tmpfs /data:uid=1000,gid=1000,mode=0700 \
    --mount "type=bind,source=$config,target=/smoke.toml,readonly" -p 127.0.0.1::4290 \
    "$image" anthub serve --config /smoke.toml)
address=$(docker port "$cid" 4290/tcp)
if ! key=$(curl -fsS --retry 10 --retry-connrefused --retry-delay 1 --max-time 3 \
    "http://$address/api/signing-key"); then
    docker logs "$cid" >&2
    exit 1
fi
printf '%s\n' "$key" | ssh-keygen -lf - | grep ' (ED25519)$'
