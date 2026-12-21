#!/bin/bash
# First boot of the Kafka EC2 (Amazon Linux 2023): Apache Kafka in KRaft mode, one node.
# Appended to user data by kafka_ec2.tf after /etc/agristream/kafka.env is written.
#
#   INTERNAL :9092 PLAINTEXT    Spark and web backend (security group: Spark only)
#   IOT      :9094 SASL_SSL     IoT Core rule action, SCRAM-SHA-512 user from Secrets Manager
#   CONTROLLER localhost:9093   KRaft controller
#
# IoT Core verifies the broker certificate against the host name in bootstrap.servers (the
# instance's private DNS name), so the certificate carries that name and the private IP.
# The private IP survives stop/start; a replaced instance gets a new CA and truststore.
set -euo pipefail  # no xtrace: the log must not contain passwords
# shellcheck disable=SC1091
source /etc/agristream/kafka.env

dnf install -y java-21-amazon-corretto-headless openssl jq tar
useradd --system --home-dir /var/lib/kafka --create-home --shell /sbin/nologin kafka || true

cd /opt
curl -fsSL --retry 5 -o kafka.tgz "https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/kafka_2.13-${KAFKA_VERSION}.tgz"
tar xzf kafka.tgz
ln -sfn "/opt/kafka_2.13-${KAFKA_VERSION}" /opt/kafka

TOKEN=$(curl -fsS -X PUT http://169.254.169.254/latest/api/token -H 'X-aws-ec2-metadata-token-ttl-seconds: 300')
metadata() { curl -fsS -H "X-aws-ec2-metadata-token: $TOKEN" "http://169.254.169.254/latest/meta-data/$1"; }
IP=$(metadata local-ipv4)
DNS=$(metadata local-hostname)

# --- TLS: private CA, broker certificate, truststore for IoT Core ------------------------------
SSL=/etc/kafka/ssl
mkdir -p "$SSL"
cd "$SSL"
openssl req -x509 -newkey rsa:2048 -nodes -days 825 -subj "/CN=agristream-kafka-ca" -keyout ca.key -out ca.crt
openssl req -newkey rsa:2048 -nodes -subj "/CN=${DNS}" -keyout broker.key -out broker.csr
printf 'subjectAltName=DNS:%s,IP:%s\nextendedKeyUsage=serverAuth\n' "$DNS" "$IP" > broker.ext
openssl x509 -req -in broker.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 825 -sha256 -extfile broker.ext -out broker.crt
KEYSTORE_PASSWORD=$(openssl rand -hex 16)
openssl pkcs12 -export -in broker.crt -inkey broker.key -certfile ca.crt -name broker -out broker.p12 -passout "pass:${KEYSTORE_PASSWORD}"
keytool -importcert -noprompt -alias agristream-ca -file ca.crt -keystore truststore.jks -storetype JKS -storepass "$TRUSTSTORE_PASSWORD"
aws secretsmanager put-secret-value --region "$AWS_REGION" --secret-id "$TRUSTSTORE_SECRET_ID" --secret-binary fileb://truststore.jks
rm -f ca.key broker.csr
chown -R kafka:kafka "$SSL"
chmod 600 "$SSL"/*

# --- SCRAM user for IoT Core ----------------------------------------------------------------------
SECRET=$(aws secretsmanager get-secret-value --region "$AWS_REGION" --secret-id "$SCRAM_SECRET_ID" --query SecretString --output text)
SCRAM_USER=$(jq -r .username <<<"$SECRET")
SCRAM_PASSWORD=$(jq -r .password <<<"$SECRET")

# --- broker configuration ---------------------------------------------------------------------------
mkdir -p /etc/kafka /var/lib/kafka/data
cat > /etc/kafka/server.properties <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
controller.listener.names=CONTROLLER
listeners=INTERNAL://0.0.0.0:9092,IOT://0.0.0.0:9094,CONTROLLER://localhost:9093
advertised.listeners=INTERNAL://${IP}:9092,IOT://${DNS}:9094
listener.security.protocol.map=INTERNAL:PLAINTEXT,IOT:SASL_SSL,CONTROLLER:PLAINTEXT
inter.broker.listener.name=INTERNAL
sasl.enabled.mechanisms=SCRAM-SHA-512
listener.name.iot.sasl.enabled.mechanisms=SCRAM-SHA-512
listener.name.iot.scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
ssl.keystore.type=PKCS12
ssl.keystore.location=${SSL}/broker.p12
ssl.keystore.password=${KEYSTORE_PASSWORD}
ssl.key.password=${KEYSTORE_PASSWORD}
ssl.client.auth=none
log.dirs=/var/lib/kafka/data
num.partitions=3
default.replication.factor=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
auto.create.topics.enable=false
log.retention.hours=168
group.initial.rebalance.delay.ms=0
EOF
chmod 600 /etc/kafka/server.properties

/opt/kafka/bin/kafka-storage.sh format --config /etc/kafka/server.properties \
  --cluster-id "$(/opt/kafka/bin/kafka-storage.sh random-uuid)" \
  --add-scram "SCRAM-SHA-512=[name=${SCRAM_USER},password=${SCRAM_PASSWORD}]"
chown -R kafka:kafka /etc/kafka /var/lib/kafka "/opt/kafka_2.13-${KAFKA_VERSION}"

cat > /etc/systemd/system/kafka.service <<'EOF'
[Unit]
Description=Apache Kafka (KRaft, single node)
After=network-online.target
Wants=network-online.target

[Service]
User=kafka
Environment="KAFKA_HEAP_OPTS=-Xms768m -Xmx768m"
ExecStart=/opt/kafka/bin/kafka-server-start.sh /etc/kafka/server.properties
Restart=on-failure
RestartSec=5
LimitNOFILE=100000

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable --now kafka

# --- topics ------------------------------------------------------------------------------------------
for _ in $(seq 1 30); do
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${IP}:9092" --list >/dev/null 2>&1 && break
  sleep 5
done
for entry in $TOPICS; do
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${IP}:9092" --create --if-not-exists \
    --topic "${entry%%:*}" --partitions "${entry##*:}" --replication-factor 1 \
    --config "retention.ms=${TOPIC_RETENTION_MS}"
done
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "${IP}:9092" --list
date -u +%Y-%m-%dT%H:%M:%SZ > /etc/agristream/boot-done
echo "agristream: Kafka ready on ${DNS} (IOT 9094) and ${IP} (INTERNAL 9092)"
