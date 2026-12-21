#!/bin/sh
# Makes the test certificates: a certificate authority of the tests' own
# (ca.pem), the brokers' certificate for "localhost" and 127.0.0.1 signed by
# it (server.pem, server.key), a client certificate for mTLS (client.pem,
# client.key), and another authority that signed nothing here
# (other-ca.pem), to check a broker signed by someone else is refused.
# Valid for 100 years; test keys only, never used anywhere else. Run from
# this folder.
set -eu
cd "$(dirname "$0")"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 36500 \
  -subj "/CN=binx kafka test CA" -keyout ca.key -out ca.pem 2>/dev/null
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 36500 \
  -subj "/CN=another test CA" -keyout "$tmp/other.key" -out other-ca.pem 2>/dev/null

openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -subj "/CN=localhost" -keyout server.key -out "$tmp/server.csr" 2>/dev/null
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=serverAuth\n' > "$tmp/ext"
openssl x509 -req -in "$tmp/server.csr" -CA ca.pem -CAkey ca.key -CAcreateserial -CAserial "$tmp/ca.srl" \
  -days 36500 -extfile "$tmp/ext" -out server.pem 2>/dev/null

openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -subj "/CN=depot-laval" -keyout client.key -out "$tmp/client.csr" 2>/dev/null
printf 'basicConstraints=CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=clientAuth\n' > "$tmp/cext"
openssl x509 -req -in "$tmp/client.csr" -CA ca.pem -CAkey ca.key -CAserial "$tmp/ca.srl" \
  -days 36500 -extfile "$tmp/cext" -out client.pem 2>/dev/null

# The CA's key isn't needed after this.
rm -f ca.key
chmod 644 server.key client.key
