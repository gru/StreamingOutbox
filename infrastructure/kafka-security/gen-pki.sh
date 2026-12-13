#!/usr/bin/env bash
# Тестовое PKI secure-режима стенда (docker-compose.secure.yml, сервис kafka-pki).
# Выпускает собственный CA, сертификаты брокеров (SAN — имена брокеров) и
# клиентский сертификат outbox-сервиса, собирает хранилища брокеров (PKCS12).
# Идемпотентен: существующий CA не пересоздаёт — thumbprint клиентского
# сертификата стабилен между запусками.
#   $PKI_DIR         CA, ключи, хранилища брокеров, клиентский сертификат и
#                    файл пароля хранилищ credentials (том kafka_pki — только
#                    брокеры, у них /etc/kafka/secrets, и kafka-acl-init);
#   $PKI_PUBLIC_DIR  CA-сертификат и p12 клиента (том kafka_pki_public —
#                    установщик хранилища и контейнеры cdc-outbox);
#   $PKI_PASSWORD    пароль хранилищ и p12; $PKI_CLIENT_CN — CN клиента;
#   $PKI_BROKERS     имена брокеров через пробел.
# Печатает THUMBPRINT=<SHA-1 клиентского сертификата> — значение
# CdcOutbox:Kafka:SslCertificateThumbprint (scripts/stand.sh up --secure).
set -euo pipefail
: "${PKI_DIR:?}" "${PKI_PUBLIC_DIR:?}" "${PKI_PASSWORD:?}" "${PKI_CLIENT_CN:?}" "${PKI_BROKERS:?}"

days=3650

thumbprint() { openssl x509 -in "$1" -noout -fingerprint -sha1 | sed 's/.*=//; s/://g'; }

cd "${PKI_DIR}"
if [ -f client.crt ]; then
  echo "PKI уже выпущен — используется существующий CA"
  echo "THUMBPRINT=$(thumbprint client.crt)"
  exit 0
fi

echo "[kafka-pki] Выпуск CA и сертификатов (CN клиента: ${PKI_CLIENT_CN})"
openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days "${days}" \
  -subj "/CN=streaming-outbox-test-ca" \
  -keyout ca.key -out ca.crt \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign"

for broker in ${PKI_BROKERS}; do
  openssl req -new -newkey rsa:2048 -nodes -sha256 -subj "/CN=${broker}" \
    -keyout "${broker}.key" -out "${broker}.csr"
  openssl x509 -req -in "${broker}.csr" -CA ca.crt -CAkey ca.key -CAcreateserial \
    -sha256 -days "${days}" -out "${broker}.crt" \
    -extfile <(printf 'basicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:%s\n' "${broker}")
  openssl pkcs12 -export -inkey "${broker}.key" -in "${broker}.crt" -certfile ca.crt \
    -name "${broker}" -out "${broker}.p12" -passout "pass:${PKI_PASSWORD}"
done

openssl req -new -newkey rsa:2048 -nodes -sha256 -subj "/CN=${PKI_CLIENT_CN}" \
  -keyout client.key -out client.csr
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -sha256 -days "${days}" -out client.crt \
  -extfile <(printf 'basicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth\n')
openssl pkcs12 -export -inkey client.key -in client.crt -certfile ca.crt \
  -name "${PKI_CLIENT_CN}" -out client.p12 -passout "pass:${PKI_PASSWORD}"

# truststore брокеров — keytool: формат надёжно читается JVM брокера
keytool -importcert -noprompt -alias streaming-outbox-test-ca -file ca.crt \
  -keystore truststore.p12 -storetype PKCS12 -storepass "${PKI_PASSWORD}"

# пароль хранилищ файлом — схема секретов образа apache/kafka
# (KAFKA_SSL_*_CREDENTIALS; читает пользователь брокера appuser)
printf '%s' "${PKI_PASSWORD}" > credentials

cp ca.crt client.p12 "${PKI_PUBLIC_DIR}/"
rm -f ./*.csr
chmod 755 . "${PKI_PUBLIC_DIR}"
chmod 600 ./*.key
chmod 644 ./*.crt ./*.p12 ./credentials "${PKI_PUBLIC_DIR}"/*
echo "[kafka-pki] Готово: CA, брокеры (${PKI_BROKERS// /,}), клиент ${PKI_CLIENT_CN}"
echo "THUMBPRINT=$(thumbprint client.crt)"
