#!/usr/bin/env bash
# ==============================================================================
# Khoi tao chung chi TLS (CA + Server SAN) va tep mat khau bam cho Mosquitto
# Chay 1 lan tren VM-1 (vm-edge-mqtt) truoc khi bat docker-compose.edge.yml
# ==============================================================================
set -euo pipefail

EDGE_IP="${1:-74.176.209.42}"
BASE_DIR="$(cd "$(dirname "$0")" && pwd)"
CERT_DIR="$BASE_DIR/certs"
CONF_DIR="$BASE_DIR/config"

mkdir -p "$CERT_DIR" "$CONF_DIR"

echo "[1/3] Tao Self-Signed Root CA (ca.crt, ca.key)..."
openssl genrsa -out "$CERT_DIR/ca.key" 2048
openssl req -x509 -new -nodes -key "$CERT_DIR/ca.key" -sha256 -days 365 \
  -subj "/C=VN/ST=HCMC/O=HCMUE-COMP1313/CN=ColdChain-IoT-CA" \
  -out "$CERT_DIR/ca.crt"

echo "[2/3] Tao Server Certificate voi SAN cho IP $EDGE_IP..."
cat > "$CERT_DIR/san.cnf" <<EOF
[req]
distinguished_name = req_distinguished_name
req_extensions = v3_req
prompt = no

[req_distinguished_name]
C = VN
ST = HCMC
O = HCMUE-COMP1313
CN = $EDGE_IP

[v3_req]
keyUsage = critical, digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = @alt_names

[alt_names]
IP.1 = $EDGE_IP
IP.2 = 127.0.0.1
DNS.1 = mosquitto-hcm
DNS.2 = mosquitto-hn
DNS.3 = haproxy-mqtt
DNS.4 = localhost
EOF

openssl genrsa -out "$CERT_DIR/server.key" 2048
openssl req -new -key "$CERT_DIR/server.key" -out "$CERT_DIR/server.csr" -config "$CERT_DIR/san.cnf"
openssl x509 -req -in "$CERT_DIR/server.csr" -CA "$CERT_DIR/ca.crt" -CAkey "$CERT_DIR/ca.key" \
  -CAcreateserial -out "$CERT_DIR/server.crt" -days 365 -sha256 \
  -extfile "$CERT_DIR/san.cnf" -extensions v3_req

# Quyen doc cho container eclipse-mosquitto (uid 1883)
chmod 644 "$CERT_DIR/ca.crt" "$CERT_DIR/server.crt" "$CERT_DIR/server.key"
rm -f "$CERT_DIR/server.csr" "$CERT_DIR/san.cnf"

echo "[3/3] Tao tep mat khau bam (mosquitto_passwd) cho cac thiet bi & Bridge..."
PASSWD_FILE="$CONF_DIR/passwd"
rm -f "$PASSWD_FILE"
touch "$PASSWD_FILE"

docker run --rm -v "$CONF_DIR:/mosquitto/config" eclipse-mosquitto:2 sh -c '
  mosquitto_passwd -b /mosquitto/config/passwd bridge-core   "Bridge@Core2026!"
  mosquitto_passwd -b /mosquitto/config/passwd bench-runner  "Bench@Run2026!"
  mosquitto_passwd -b /mosquitto/config/passwd hcm-fridge-01 "HcmFridge01@2026!"
  mosquitto_passwd -b /mosquitto/config/passwd hcm-fridge-02 "HcmFridge02@2026!"
  mosquitto_passwd -b /mosquitto/config/passwd hn-fridge-01  "HnFridge01@2026!"
  chmod 644 /mosquitto/config/passwd
'

echo "[OK] Da tao xong chung chi TLS tai $CERT_DIR va tep mat khau tai $PASSWD_FILE"
