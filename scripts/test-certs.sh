#!/usr/bin/env bash
# Test-only TLS material: a CA, a server certificate for localhost/127.0.0.1
# signed by it (with its key in one PEM for mongod), a client certificate,
# and an unrelated CA for negative verification tests. Generated on every
# machine; never commit the output.
set -euo pipefail
OUT="${1:-$(cd "$(dirname "$0")/.." && pwd)/.test/certs}"
mkdir -p "$OUT"
cd "$OUT"
if [[ -f server.pem && -f ca.pem && -f other-ca.pem && -f client.pem ]]; then
    echo "certificates exist in $OUT"
    exit 0
fi
openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj "/CN=okkama-mongodb test CA" \
    -keyout ca-key.pem -out ca.pem 2>/dev/null
openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj "/CN=unrelated test CA" \
    -keyout other-ca-key.pem -out other-ca.pem 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" \
    -keyout server-key.pem -out server.csr 2>/dev/null
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth,clientAuth\n' > server.ext
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 30 \
    -extfile server.ext -out server-cert.pem 2>/dev/null
cat server-cert.pem server-key.pem > server.pem
openssl req -newkey rsa:2048 -nodes -subj "/CN=okkama-client/OU=tests/O=okkama-mongodb" \
    -keyout client-key.pem -out client.csr 2>/dev/null
printf 'basicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth\n' > client.ext
openssl x509 -req -in client.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 30 \
    -extfile client.ext -out client-cert.pem 2>/dev/null
cat client-cert.pem client-key.pem > client.pem
rm -f server.csr server.ext client.csr client.ext ca.srl
# mongod runs as uid 999 in the official image.
chmod 644 ./*.pem
echo "certificates written to $OUT"
