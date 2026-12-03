#!/usr/bin/env bash
set -euo pipefail

CERT_DIR="${1:-./.certs}"
CERT_FILE="$CERT_DIR/127.0.0.1.pem"
KEY_FILE="$CERT_DIR/127.0.0.1-key.pem"

echo "==> 1. Checking mkcert..."
if ! command -v mkcert >/dev/null 2>&1; then
    if command -v brew >/dev/null 2>&1; then
        brew install mkcert
    else
        echo "Error: mkcert not found and Homebrew is unavailable." >&2
        exit 1
    fi
fi

echo "==> 2. Installing local root CA into system trust store..."
mkcert -install

echo "==> 3. Generating local TLS certificate and key in $CERT_DIR..."
mkdir -p "$CERT_DIR"
mkcert -cert-file "$CERT_FILE" -key-file "$KEY_FILE" 127.0.0.1 localhost

echo "==> 4. Adding mkcert root CA to active Python certifi bundle..."
CA_ROOT="$(mkcert -CAROOT)/rootCA.pem"
CERTIFI_BUNDLE="$(python3 -c 'import certifi; print(certifi.where())' 2>/dev/null || true)"

if [[ -n "$CERTIFI_BUNDLE" && -f "$CERTIFI_BUNDLE" ]]; then
    if ! grep -Fq "$(sed -n '2p' "$CA_ROOT")" "$CERTIFI_BUNDLE"; then
        cat "$CA_ROOT" >> "$CERTIFI_BUNDLE"
        echo "Added root CA to $CERTIFI_BUNDLE"
    else
        echo "Root CA already present in $CERTIFI_BUNDLE"
    fi
else
    echo "Warning: certifi not found in active Python env. Export REQUESTS_CA_BUNDLE=\"$CA_ROOT\" manually."
fi

echo ""
echo "✅ Certificates ready:"
echo "  Cert: $CERT_FILE"
echo "  Key:  $KEY_FILE"
echo ""
echo "Start Azurite with:"
echo "  azurite --oauth basic --cert $CERT_FILE --key $KEY_FILE --location ./Azurite"
