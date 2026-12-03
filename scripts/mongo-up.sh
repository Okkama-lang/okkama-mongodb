#!/usr/bin/env bash
# Starts the test deployment (Docker): a single-node replica set "rs0" with
# authentication (keyFile) and TLS offered (preferTLS: plain and TLS clients),
# and creates the test users. Optionally also a standalone server without
# replication, TLS or authentication (MONGODB_STANDALONE=1).
#
# Test-only credentials come from the environment; the defaults below are
# placeholders for a throwaway local container, not secrets.
#
#   scripts/mongo-up.sh                      # replica set on 127.0.0.1:37017
#   MONGODB_STANDALONE=1 scripts/mongo-up.sh # plus a standalone on 127.0.0.1:37018
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
IMAGE="${MONGODB_IMAGE:-mongo:8.0}"
NAME="${MONGODB_CONTAINER:-okkama-mongodb-test}"
PORT="${MONGODB_PORT:-37017}"
ADMIN_PASSWORD="${MONGODB_TEST_ADMIN_PASSWORD:-admin-test-only}"
PASSWORD="${MONGODB_TEST_PASSWORD:-okkama-test-only}"
"$ROOT/scripts/test-certs.sh" "$ROOT/.test/certs" >/dev/null
mkdir -p "$ROOT/.test/mongo"
if [[ ! -f "$ROOT/.test/mongo/keyfile" ]]; then
    # Replica set members authenticate to each other with this; test-only.
    openssl rand -base64 48 > "$ROOT/.test/mongo/keyfile"
fi
if docker container inspect "$NAME" >/dev/null 2>&1; then
    docker start "$NAME" >/dev/null
else
    docker run -d --name "$NAME" -p "127.0.0.1:$PORT:$PORT" \
        --memory 1g --cpus 2 \
        -v "$ROOT/.test/certs:/etc/okkama-certs:ro" \
        -v "$ROOT/.test/mongo/keyfile:/etc/okkama-keyfile:ro" \
        --entrypoint bash "$IMAGE" -c "
            install -m 400 -o mongodb -g mongodb /etc/okkama-keyfile /tmp/keyfile &&
            exec docker-entrypoint.sh mongod --replSet rs0 --port $PORT --bind_ip_all \
                --keyFile /tmp/keyfile \
                --tlsMode preferTLS \
                --tlsCertificateKeyFile /etc/okkama-certs/server.pem \
                --tlsCAFile /etc/okkama-certs/ca.pem \
                --tlsAllowConnectionsWithoutCertificates \
                --wiredTigerCacheSizeGB 0.25" >/dev/null
fi
shell() {
    docker exec -i "$NAME" mongosh --quiet --port "$PORT" "$@"
}
for _ in $(seq 1 60); do
    if shell --eval "db.adminCommand({ping: 1}).ok" >/dev/null 2>&1; then break; fi
    sleep 1
done
# Initiate once (the localhost exception allows it before any user exists).
if ! shell --eval "rs.status().ok" >/dev/null 2>&1; then
    shell --eval "rs.initiate({_id: 'rs0', members: [{_id: 0, host: '127.0.0.1:$PORT'}]})" >/dev/null 2>&1 || true
fi
for _ in $(seq 1 60); do
    if shell --eval "db.hello().isWritablePrimary" 2>/dev/null | grep -q true; then break; fi
    if shell -u admin -p "$ADMIN_PASSWORD" --authenticationDatabase admin --eval "db.hello().isWritablePrimary" 2>/dev/null | grep -q true; then break; fi
    sleep 1
done
# The X.509 user is the client certificate's subject in RFC 2253 form.
SUBJECT="$(openssl x509 -in "$ROOT/.test/certs/client-cert.pem" -noout -subject -nameopt RFC2253 | sed 's/^subject=//')"
# The first user goes in through the localhost exception; the rest as admin.
shell --eval "db.getSiblingDB('admin').createUser({user: 'admin', pwd: '$ADMIN_PASSWORD', roles: ['root']})" >/dev/null 2>&1 || true
shell -u admin -p "$ADMIN_PASSWORD" --authenticationDatabase admin <<JS >/dev/null
const admin = db.getSiblingDB('admin');
if (!admin.getUser('okkama')) {
  admin.createUser({user: 'okkama', pwd: '$PASSWORD',
    roles: ['readWriteAnyDatabase', 'dbAdminAnyDatabase', 'clusterMonitor']});
}
if (!admin.getUser('okkama_ro')) {
  admin.createUser({user: 'okkama_ro', pwd: '$PASSWORD', roles: [{role: 'read', db: 'okkama_test'}]});
}
const external = db.getSiblingDB('\$external');
const subject = '$SUBJECT';
if (!external.getUser(subject)) {
  external.createUser({user: subject, roles: [{role: 'readWrite', db: 'okkama_test'}]});
}
JS
if ! shell -u okkama -p "$PASSWORD" --authenticationDatabase admin --eval "db.hello().isWritablePrimary" | grep -q true; then
    echo "the replica set did not come up" >&2
    docker logs --tail 30 "$NAME" >&2
    exit 1
fi
echo "MongoDB $IMAGE replica set rs0 on 127.0.0.1:$PORT (container $NAME)"

if [[ "${MONGODB_STANDALONE:-0}" == "1" ]]; then
    SNAME="${MONGODB_STANDALONE_CONTAINER:-okkama-mongodb-standalone}"
    SPORT="${MONGODB_STANDALONE_PORT:-37018}"
    if docker container inspect "$SNAME" >/dev/null 2>&1; then
        docker start "$SNAME" >/dev/null
    else
        docker run -d --name "$SNAME" -p "127.0.0.1:$SPORT:27017" --memory 512m --cpus 1 \
            "$IMAGE" --wiredTigerCacheSizeGB 0.25 >/dev/null
    fi
    for _ in $(seq 1 60); do
        if docker exec "$SNAME" mongosh --quiet --eval "db.adminCommand({ping: 1}).ok" >/dev/null 2>&1; then break; fi
        sleep 1
    done
    echo "MongoDB $IMAGE standalone on 127.0.0.1:$SPORT (container $SNAME)"
fi
