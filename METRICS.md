# Метрики outbox-сервиса

Экспорт — Prometheus, эндпоинт `/metrics`. Все метрики несут единый label `slot` — имя replication slot: процесс обслуживает один слот, label сводит наблюдения пары Active-Passive и нескольких слотов общего мониторинга. Имена строятся как `outbox_<подсистема>_<показатель>`: `processor` — цикл доставки, `checkpoint` — сохранение контрольных точек позиции, `slot` — соединение с слотом, `heartbeat` — продвижение позиции в простое; без подсистемы — свойства сообщения. Исключение одно: `outbox_skipped_messages_total` дополнительно несёт label `reason` — вид некорректных данных. Важные для мониторинга отмечены словом «важная».

## Процессор доставки

- `outbox_processor_is_active` — **важная**. Gauge. Активность экземпляра: `1` — лидер пары Active-Passive (доставляет), `0` — standby (экземпляр жив, доставки нет). В паре ровно один со значением `1`.
- `outbox_processor_last_iteration_timestamp_seconds` — **важная**. Gauge. Unix time последней итерации цикла отправки — регулярность обработки, детектор зависания. В простое обновляется heartbeat'ами.
- `outbox_processor_sent_messages_total` — **важная**. Counter. Подтверждённо отправленные (ACK брокера) сообщения за время работы экземпляра; скорость доставки — `rate(...[5m])`.
- `outbox_processor_errors_total` — **важная**. Counter. Ошибки процессора (чтение, публикация, checkpoint; включает каждый пропуск некорректных данных); мониторить прирост `increase(...[5m])`.
- `outbox_processor_read_messages_current` — Gauge. Декодировано из слота с момента запуска; обнуляется при рестарте, повторная декодировка при переподключении — норма at-least-once. Фиксация значения на границе `QueueCapacity` — чтение остановлено backpressure'ом.
- `outbox_processor_pending_events_current` — Gauge. События, отправленные в Kafka, но ещё не зафиксированные commit'ом транзакции (in-flight). Рост — брокер не успевает подтверждать.
- `outbox_processor_publish_latency_seconds` — Histogram. Время от отправки события в Kafka до подтверждения (ACK) — приём со стороны брокера.

## Сообщение

- `outbox_message_age_seconds` — **важная**. Histogram. Сквозная задержка доставки: сохранение в outbox → ACK брокера; наблюдается в момент ACK, включает ожидание в очереди чтения и повторах.
- `outbox_skipped_messages_total` — **важная**. Counter с label `reason`: `frame` — пропущенный кадр OBX из WAL (кадр целиком, атомарно), `headers` — сообщение, заголовки которого не являются JSON-объектом строк (из WAL и из страховочных партиций). Алерт — на любое увеличение: эти данные в Kafka не доставлены (ошибки формата детерминированы и не ретраятся — AGENTS.md «Контракты данных» → «Некорректные данные»); каждый пропуск одновременно учитывается в `outbox_processor_errors_total`. Повторное чтение кадра после переподключения считается повторно — норма at-least-once.

## Контрольные точки (checkpoint)

- `outbox_checkpoint_age_seconds` — **важная**. Gauge. Время с последнего подтверждённо сохранённого checkpoint. Рекомендация по алертингу: рост при `checkpoint_lag_bytes > 0` — доставка идёт, но позиция не фиксируется (проблема сохранения), алерт при возрасте > `2 × CheckpointIntervalSeconds`; простой (`lag = 0`, `pending = 0`) здоров, пока позицию двигают heartbeat'ы: у активного экземпляра (`is_active = 1`) возраст дольше `HeartbeatIntervalSeconds + 2 × CheckpointIntervalSeconds` — heartbeat не проходит до сохранения checkpoint, алерт.
- `outbox_checkpoint_lag_bytes` — **важная**. Gauge. Прочитанная позиция WAL минус подтверждённый checkpoint, байты — объём повторной доставки при переключении активного экземпляра.
- `outbox_checkpoint_errors_total` — Counter. Ошибки сохранения checkpoint.
- `outbox_checkpoint_skips_total` — **важная**. Counter. Принятия позиции слота как checkpoint на старте: confirmed_flush опережал сохранённый checkpoint, окно между позициями пропускается. Алерт — на любое увеличение (доставка окна недоказуема).

## Heartbeat

- `outbox_heartbeats_total` — Counter. Heartbeat-сообщения, прошедшие конвейер и продвинувшие позицию доставки (AGENTS.md «Контракты данных» → «Heartbeat»); в `read_messages_current` и `sent_messages_total` не входят. У активного экземпляра (`is_active = 1`) растёт и в простое (`rate(...[5m])` ≈ `1 / HeartbeatIntervalSeconds`); отсутствие роста — heartbeat не проходит конвейер (отправка, чтение, публикация или сохранение checkpoint).

## Слот и переключения

- `outbox_slot_reconnects_total` — Counter. Переподключения к replication slot (failover/switchover PostgreSQL, сетевые сбои) — нестабильность соединения к PostgreSQL.
- `outbox_failovers_total` — Counter. Получения лидерства в контрольной группе (первое избрание = 1, каждая смена лидера +1); перезапуск процесса обнуляет, у standby серия отсутствует до первого избрания.

## Страховочные партиции и авто-восстановление 24/7

- `outbox_future_partitions_count` — **важная**. Gauge. Текущее количество предсозданных будущих часовых страховочных партиций. Алерт при падении ниже половины `PrecreateHours` (например `< 24`).
- `outbox_partitions_created_total` — Counter. Общее количество созданных часовых страховочных партиций.
- `outbox_partitions_dropped_total` — Counter. Общее количество удалённых доставленных часовых страховочных партиций.
- `outbox_partition_auto_recoveries_total` — **важная**. Counter. Количество выполненных циклов автоматического 24/7 восстановления из страховочных партиций. Алерт на любое увеличение (сигнал о потере/инвалидации слота или смене кластера PostgreSQL — доставка восстановлена автоматически, но стоит разобрать первопричину).
- `outbox_partition_recovered_messages_total` — Counter. Количество сообщений, дочитанных и опубликованных в Kafka из снапшота страховочных партиций при авто-восстановлении.

## Базовый набор мониторинга

Пять показателей здоровья: активность (`is_active`), регулярность (`last_iteration`), скорость доставки (`rate(sent_messages_total[5m])`), ошибки (`increase(errors_total[5m])`), задержка доставки (`message_age_seconds`). Целостность данных: `increase(skipped_messages_total[5m])` равен 0 (по `reason`). Для пары Active-Passive дополнительно: ровно один `is_active=1` при живых обоих таргетах, переключение — `increase(failovers_total[15m])`, своевременность сохранения позиции и объём повторной доставки — `checkpoint_age_seconds`/`checkpoint_lag_bytes`; продвижение позиции в простое — `increase(heartbeats_total[5m]) > 0` у активного экземпляра.
