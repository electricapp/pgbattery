#!/usr/bin/env bash
#
# The certificates in this folder, for the tests of peer TLS: an authority with
# two certificates for the same address, one after the other, and a stranger's.
# Nothing else uses these keys. They are valid for 100 years.

set -euo pipefail

cd "$(dirname "$0")"

authority() {
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 36500 \
    -subj "/CN=pgbattery test authority" -keyout "$1.key" -out "$1.pem"
}

node() {
  openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
    -subj "/CN=pgbattery test node" -keyout "$2.key" -out "$2.csr"
  openssl x509 -req -in "$2.csr" -CA "$1.pem" -CAkey "$1.key" -days 36500 -out "$2.pem" \
    -extfile <(printf 'subjectAltName=IP:172.28.0.12\nbasicConstraints=CA:FALSE\n')
  rm "$2.csr"
}

authority ca
node ca first
node ca next
authority other-ca
node other-ca stranger
rm -f ca.key other-ca.* ./*.srl
