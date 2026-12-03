#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
WEEK2_DIR="$(cd -- "$SCRIPT_DIR/.." && pwd)"
CERT_DIR="$SCRIPT_DIR/certs"
CERT_FILE="$CERT_DIR/cert.pem"
KEY_FILE="$CERT_DIR/key.pem"
API_CA_FILE="$WEEK2_DIR/task4/rootCA.pem"

echo "==> Checking mkcert..."
if ! command -v mkcert >/dev/null 2>&1; then
    if command -v brew >/dev/null 2>&1; then
        brew install mkcert
    else
        echo "Error: mkcert is not installed. Install mkcert, then run this script again." >&2
        exit 1
    fi
fi

echo "==> Installing mkcert's local CA into this system's trust store..."
mkcert -install

echo "==> Generating Azurite TLS certificate and key..."
mkdir -p "$CERT_DIR"
mkcert -cert-file "$CERT_FILE" -key-file "$KEY_FILE" azurite localhost 127.0.0.1

CA_ROOT="$(mkcert -CAROOT)/rootCA.pem"
if [[ ! -f "$CA_ROOT" ]]; then
    echo "Error: mkcert root CA not found at $CA_ROOT" >&2
    exit 1
fi

echo "==> Copying mkcert root CA for the API container..."
cp "$CA_ROOT" "$API_CA_FILE"

echo ""
echo "Certificates ready:"
echo "  Azurite certificate: $CERT_FILE"
echo "  Azurite private key: $KEY_FILE"
echo "  API root CA:         $API_CA_FILE"
echo ""
echo "Start the stack from $WEEK2_DIR with:"
echo "  docker compose up --build"
