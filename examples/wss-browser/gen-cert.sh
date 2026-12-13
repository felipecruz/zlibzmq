#!/bin/sh
# SPDX-License-Identifier: MPL-2.0
# Makes a self-signed certificate for localhost (cert.pem, key.pem in the
# current directory) for server.c. Browsers won't trust it until you accept
# it once (see index.html); `mkcert localhost 127.0.0.1` makes one they trust.
set -eu
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
    -keyout key.pem -out cert.pem -days 365 -subj "/CN=localhost" \
    -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" 2>/dev/null
echo "wrote cert.pem and key.pem (localhost, valid for a year)"
