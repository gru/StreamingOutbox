#!/usr/bin/env bash
# Права принципала outbox-сервиса — таблица ACL AGENTS.md «Контракт с
# Kafka-окружением» (docker-compose.secure.yml, сервис kafka-acl-init).
# Принципал — DN клиентского сертификата (User:<DN>), вычисляется из самого
# сертификата: ручного дублирования имени нет. Идемпотентно (kafka-acls --add не
# создаёт дубликатов). Подключение — инфраструктурным PLAINTEXT-листенером
# (принципал ANONYMOUS — super user).
#   $ACL_BOOTSTRAP        адрес брокера PLAINTEXT-листенера;
#   $ACL_CLIENT_CERT      клиентский сертификат сервиса (PEM);
#   $ACL_SLOT             имя replication slot — основа transactional.id и
#                         контрольной группы (формула cdc-outbox-<slot>);
#   $ACL_EVENTS_TOPIC     топик событий; $ACL_CHECKPOINT_TOPIC — топик checkpoint-стора.
set -euo pipefail
: "${ACL_BOOTSTRAP:?}" "${ACL_CLIENT_CERT:?}" "${ACL_EVENTS_TOPIC:?}" "${ACL_CHECKPOINT_TOPIC:?}" "${ACL_SLOT:?}"

principal="User:$(openssl x509 -in "${ACL_CLIENT_CERT}" -noout -subject -nameopt RFC2253 | sed 's/^subject=//')"
id="cdc-outbox-${ACL_SLOT}"

acls() { /opt/kafka/bin/kafka-acls.sh --bootstrap-server "${ACL_BOOTSTRAP}" "$@"; }

echo "[kafka-acl-init] Выдача прав принципалу ${principal}"
# транзакционный продюсер: InitProducerId (fencing) / FindCoordinator
acls --add --allow-principal "${principal}" --operation Write --operation Describe --transactional-id "${id}"
# контроль-консюмер арбитража
acls --add --allow-principal "${principal}" --operation Read --operation Describe --group "${id}"
# чтец ReadLatest: фиктивная группа консюмера с явным назначением партиции
# (OutboxProducerConfig.BuildCheckpointConsumerConfig) — только поиск координатора
acls --add --allow-principal "${principal}" --operation Describe --group cdc-outbox-checkpoint-reader
# checkpoint-записи; чтение — арбитр и чтец ReadLatest
acls --add --allow-principal "${principal}" --operation Write --operation Describe --operation Read --topic "${ACL_CHECKPOINT_TOPIC}"
# продюсер событий
acls --add --allow-principal "${principal}" --operation Write --operation Describe --topic "${ACL_EVENTS_TOPIC}"

echo "PRINCIPAL=${principal}"
acls --list
