#!/bin/bash
# Private key + CSR for each farm gateway. Terraform sends only the CSR to IoT Core and writes the
# signed certificate back here, so private keys never enter Terraform state.
#   bash scripts/make-csr.sh ~/agristream-certs DT-TMU-01 DT-CLA-02
# Copy the whole folder to the machine that runs the generator (--cert-dir).
set -euo pipefail

DIR=${1:?usage: make-csr.sh <cert-dir> <farm_id>...}
shift
[ "$#" -gt 0 ] || { echo "give at least one farm_id" >&2; exit 1; }
mkdir -p "$DIR"
chmod 700 "$DIR"

for farm in "$@"; do
  if [ -f "$DIR/$farm.private.key" ]; then
    echo "$farm: key exists, kept"
  else
    openssl genrsa -out "$DIR/$farm.private.key" 2048
    chmod 600 "$DIR/$farm.private.key"
  fi
  openssl req -new -key "$DIR/$farm.private.key" -subj "/CN=$farm" -out "$DIR/$farm.csr"
  echo "$farm: CSR written"
done
curl -fsSL -o "$DIR/AmazonRootCA1.pem" https://www.amazontrust.com/repository/AmazonRootCA1.pem
ls -l "$DIR"
