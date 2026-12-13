# WAL-доставка и 24/7 авто-восстановление из часовых партиций

Документ описывает совместную работу логических WAL-сообщений (`OBX` v1), heartbeat, часовых страховочных партиций (`outbox.messages_partitioned`), физической пломбировки и автоматического восстановления 24/7 без потери данных (`at-least-once`).

---

## 1. Главная идея в двух словах

1. **Штатная доставка всегда идёт через WAL (`pg_logical_emit_message`, кадр `OBX` v1):** сервис не опрашивает таблицы, не читает heap и не нагружает `VACUUM` (таблица `outbox.messages_partitioned` **не входит** в `outbox_wal_publication`).
2. **Рядом, в той же транзакции, бизнес-сервис кладёт копию сообщения в часовую партицию `outbox.messages_partitioned` (с `clock_timestamp()`):** это «чёрный ящик» на случай аварии (переполнение `max_slot_wal_keep_size` → инвалидация слота, ручное удаление слота, failover до синхронизации слота или переключение на другой кластер PostgreSQL с новым `system_identifier`).
3. **Точные математические границы без эвристик по часам и без guard-таблиц:**
   - закрытая часовая партиция физически пломбируется (`LOCK TABLE <child> IN ACCESS EXCLUSIVE MODE` + `CHECK (false) NOT VALID`), после чего фиксируется её `sealed_lsn = pg_current_wal_insert_lsn()`;
   - heartbeat продвигает `cdc-checkpoints` (`Lsn` + `SystemIdentifier` + `Timeline`) даже в простое, поэтому запечатанные партиции удаляются через `DROP TABLE` (`lock_timeout = 50ms`, без `DELETE` и `VACUUM`) с атомарной проверкой `system_identifier` внутри SQL-функции;
   - при потере/инвалидации слота активный лидер автоматически пересоздаёт `failover = true` слот (`LSN_A`), вычисляет точную нижнюю границу партиций по `outbox.partition_registry` (`WHERE sealed_lsn IS NULL OR sealed_lsn > checkpoint.Lsn`), дочитывает события keyset-пачками внутри `REPEATABLE READ READ ONLY` снапшота (`LSN_B >= LSN_A`), фиксирует новый `cdc-checkpoints` (`LSN_A`) и возвращается в штатный WAL-стрим.

### Что такое кадр `OBX` v1

`OBX` v1 — компактный бинарный конверт (big-endian), который передаётся в `pg_logical_emit_message(true, <prefix>, <bytes>)`:
- **8-байтный заголовок:** 3 байта сигнатуры `"OBX"` (`0x4F 0x42 0x58`), 1 байт версии формата (`0x01`), 4 байта количества сообщений в кадре (`count >= 1`).
- **Тело кадра:** подряд `count` записей (`id`, `created_at` в мкс UTC, битовая маска опциональных полей, опционально `partition`, затем `topic`, `key`, `body`, `headers` и опционально `producer_key` с 4-байтной длиной перед каждым полем).
- Единый источник правды в SQL — `outbox.emit_message` (`04-wal-messages.sql`); `outbox.publish_message` (`05-partition-backup.sql`) вызывает `outbox.emit_message` и в той же транзакции вставляет страховочную строку в `outbox.messages_partitioned`.

---

## 2. Сквозная схема архитектуры (человеческий + технический разбор)

```mermaid
flowchart TD
    subgraph APP["1. Приложение (роль sys_writer)"]
        TX["Бизнес-транзакция в PostgreSQL"]
        EMIT["Запись кадра OBX v1 в WAL
outbox.emit_frame / publish_message"]
        BACKUP["Копия строки в часовую партицию
outbox.messages_partitioned (clock_timestamp)"]
    end

    subgraph PG["2. PostgreSQL 17 Primary"]
        WAL["WAL-журнал и failover-слот
pgoutput + messages=true"]
        PARTS["Часовые партиции (вне publication)
+ partition_registry + SECURITY DEFINER"]
    end

    subgraph SVC["3. Активный лидер CdcOutbox (роль sys_replication)"]
        HB["OutboxHeartbeatEmitter
продвижение позиции в простое"]
        READER["OutboxSlotReader
стрим OBX v1 + heartbeat"]
        PUB["OutboxPublisher
транзакция Kafka acks=all"]
        MAINT["OutboxPartitionMaintenanceWorker
PeriodicTimer (15 мин): ensure / drop / seal"]
        REC["PartitionRecoveryService
24/7 дочитка keyset-пачками"]
    end

    subgraph KFK["4. Kafka"]
        EVENTS["Топики событий
outbox.events и др."]
        CKPT["Топик cdc-checkpoints (compact)
Lsn + SystemIdentifier + Timeline"]
    end

    TX --> EMIT
    TX --> BACKUP
    EMIT --> WAL
    BACKUP --> PARTS
    HB -->|heartbeat| WAL
    WAL --> READER
    READER --> PUB
    PUB --> EVENTS
    PUB -->|атомарно с батчем| CKPT
    MAINT -->|SECURITY DEFINER, Pooling=false| PARTS
    REC -->|пересоздание слота| WAL
    REC -->|REPEATABLE READ keyset| PARTS
    REC --> PUB
    REC --> CKPT
```

### Расшифровка блоков простыми словами

| Блок на схеме | Что делает простыми словами | Как устроено технически |
|---|---|---|
| **1. Приложение (`sys_writer`)** | В той же транзакции, где меняет бизнес-данные, отправляет событие в быстрый WAL-канал и кладёт резервную копию в таблицу текущего часа. | `outbox.publish_message(..., p_write_to_table => true)` или батч `INSERT ... ON CONFLICT DO NOTHING` + `outbox.emit_frame($1, $2)`; прав на sequence не нужно. |
| **2. PostgreSQL 17 (`WAL` и `PARTS`)** | WAL отвечает за быструю доставку в реальном времени; часовые партиции лежат рядом как «страховка» и не участвуют в репликации таблиц. | Пустая publication `outbox_wal_publication`; слот с `failover = true`; 3 `SECURITY DEFINER`-функции в `05-partition-backup.sql` (роли `sys_replication` не нужны права владельца). |
| **3. Активный лидер (`CdcOutbox`)** | В штатном режиме читает только WAL, каждые 15 минут обслуживает партиции (без пула соединений), а при аварии слота сам чинит его и дочитывает пропущенное из таблицы. | Единый opt-in флаг `CdcOutbox:Partitions:Enabled` (по умолчанию `false` в коде, `true` в `docker-compose.yml`); `PeriodicTimer`; `OutboxHeartbeatEmitter` двигает LSN в простое. |
| **4. Kafka (`cdc-checkpoints`)** | Хранит позицию WAL и паспорт кластера БД (`SystemIdentifier`, `Timeline`) — этого хватает, чтобы обойтись без guard-таблиц в PostgreSQL. | `CheckpointState(Lsn, SystemIdentifier, Timeline)` пишется в одной Kafka-транзакции с батчем событий; все поля записи обязательны. |

---

## 3. Жизненный цикл часовой партиции и физическая пломба

```mermaid
flowchart TD
    S1["Предсоздание (ensure_partitions)
Текущий час + 48 будущих часов
sealed_lsn = NULL"]
    S2["Активная запись (1 час)
sys_writer пишет в партицию текущего часа
с clock_timestamp() вместо now()"]
    S3["Буфер закрытия (SealGraceMinutes)
Ждём 5 минут после конца часа
на завершение длинных транзакций"]
    S4["Физическая пломба (seal_closed_partitions)
1. SET LOCAL lock_timeout = 500ms
2. LOCK TABLE child IN ACCESS EXCLUSIVE MODE
3. ADD CONSTRAINT partition_sealed CHECK (false) NOT VALID
4. UPDATE sealed_lsn = pg_current_wal_insert_lsn()"]
    S5["Ожидание подтверждения доставки
checkpoint.Lsn >= sealed_lsn
+ атомарная сверка system_identifier внутри SQL"]
    S6["Удаление (drop_delivered_partitions)
SET LOCAL lock_timeout = 50ms (EXIT при конфликте)
DROP TABLE outbox.messages_YYYYMMDD_HH"]

    S1 --> S2
    S2 --> S3
    S3 --> S4
    S4 -->|lock_not_available| S3
    S4 -->|пломба установлена| S5
    S5 -->|heartbeat или события двигают LSN| S6
```

### Гарантии пломбировки и безопасного удаления

1. **Предсоздание без блокировки продовой записи (`ensure_partitions`):** новая пустая партиция создаётся отдельно через `CREATE TABLE (LIKE outbox.messages_partitioned INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES)` и присоединяется через `ALTER TABLE outbox.messages_partitioned ATTACH PARTITION ...` (`SHARE UPDATE EXCLUSIVE` на родителя в PG 12+ — не блокирует `INSERT` и `SELECT`), с `SET LOCAL lock_timeout = '500ms'` и немедленным `EXIT` при конфликте DDL.
2. **Пломбировка (`seal_closed_partitions`) блокирует только старую закрытую дочернюю партицию** (`LOCK TABLE outbox.messages_YYYYMMDD_HH IN ACCESS EXCLUSIVE MODE`, `lock_timeout = 500ms`). Родительская таблица `outbox.messages_partitioned` и активная партиция текущего часа не блокируются.
3. **Ограничение `CHECK (false) NOT VALID`:**
   - **для записи (`INSERT`):** PostgreSQL проверяет `NOT VALID`-ограничения на новых строках, поэтому запоздавший `INSERT` в запечатанный час мгновенно отклоняется с `SQLSTATE 23514`;
   - **для чтения (`SELECT` при восстановлении):** планировщик PostgreSQL не применяет constraint exclusion к `NOT VALID`-ограничениям — все ранее записанные строки остаются на 100% читаемыми для `PartitionRecoveryService`.
4. **Математическая гарантия `sealed_lsn` и `sealed_timeline`:** `pg_current_wal_insert_lsn()` и текущий WAL `timeline` фиксируются строго **после** захвата `ACCESS EXCLUSIVE` и установки `CHECK (false) NOT VALID` — это безопасно даже при `synchronous_commit = off`, ни одна транзакция с `commit_lsn > sealed_lsn` в этой ветке timeline уже не попадёт в эту партицию.
5. **Защита продовой записи, от смены кластера и смены `timeline` при `DROP TABLE` (`drop_delivered_partitions`):**
   - `DROP TABLE` на прикреплённой партиции в PostgreSQL кратковременно запрашивает `ACCESS EXCLUSIVE` на родителя `outbox.messages_partitioned`, поэтому SQL-функция удаляет не более 1 партиции за транзакцию (`LIMIT 1`) с жёстким `lock_timeout = '50ms'` и немедленным `EXIT` при `lock_not_available`; `OutboxPartitionMaintenanceWorker` вызывает её в ограниченном цикле (до `48` отдельных коротких транзакций за цикл, с мгновенным выходом при `0` удалённых), чтобы гарантированно разгребать хвост даже при `MaintenanceIntervalMinutes = 1440` (осознанный компромисс модели минимальных прав без владения таблицами для `sys_replication`: при непрерывных перекрывающихся транзакциях дольше `50ms` без пауз `DETACH PARTITION CONCURRENTLY` с прямым DDL остаётся опцией на будущее);
   - проверка `NOT pg_is_in_recovery()`, сверка `pg_control_system().system_identifier = p_expected_system_identifier` и сверка живого WAL `timeline = p_expected_timeline` (плюс проверка `sealed_timeline`) выполняются **атомарно внутри самой SQL-функции** на соединении с `Pooling = false` — исключены TOCTOU-гонки при смене кластера, нестрогом failover Patroni (`synchronous_mode_strict: false`) и PITR на том же `system_identifier`.

---

## 4. Алгоритм 24/7 авто-восстановления без потери данных

### Когда запускается восстановление (при `CdcOutbox:Partitions:Enabled = true`)

- **В рантайме (`OutboxSlotReader` / `OutboxProcessor` → `LeadershipCoordinator`):**
  - при каждом открытии `LogicalReplicationConnection` на том же соединении выполняется `IDENTIFY_SYSTEM` и сверяются `system_identifier` и WAL `timeline` с `progress` — при переключении маршрута на другой кластер или смене ветки WAL (даже если там уже есть одноимённый здоровый слот) бросается `SlotRecoveryRequiredException` для перезапуска срока через `OutboxStartupChecks` и 24/7 recovery;
  - слот инвалидирован (`invalidated` / `can no longer get changes`, либо `55000` с подтверждением `wal_status = 'lost'` / `invalidation_reason IS NOT NULL` в `pg_replication_slots`);
  - слот отсутствует (`SQLSTATE 42704`) и живая проверка каталога (`Pooling = false`) подтверждает, что подключение идёт именно к **primary** (`pg_is_in_recovery() = false`) и слота действительно нет (на standby `42704` остаётся штатным ретраем).
  - `OutboxProcessor` бросает `SlotRecoveryRequiredException`, `LeadershipCoordinator` останавливает старый срок (закрывая `IProducer`) и перезапускает `GrantAsync(..., countFailover: false)` с `RetryBackoff` при повторяющихся сбоях — без горячего цикла и без ложного накручивания `outbox_failovers_total`;
  - тот же перезапуск срока выполняет сигнал `ProducerRecoveryRequiredException` — продюсер непригоден (отказ открытия транзакции без fencing, неудачный откат без fencing; контракт — AGENTS.md «Fencing-ошибки клиента»).
  - тот же перезапуск срока выполняет fencing продюсера в цикле доставки (`LeadershipLostException`), пока партиция контрольной группы удерживается; после отзыва партиций экземпляр остаётся в standby (контракт — AGENTS.md «Fencing-ошибки клиента»).
- **На старте лидера (`OutboxStartupChecks`):**
  Сначала проверяются `cdc-checkpoints` (с обязательным достижением конца партиции до таймаута), primary-статус, `publication` (`outbox_wal_publication`) и предсоздаются 48ч партиции, затем на одном закреплённом соединении (`Pooling = false`) берётся сессионный `pg_advisory_lock` на слот и `FindRecoveryReason` запускает восстановление (или первичную сверку) при любом из условий:
  1. Слот инвалидирован (`slot.IsInvalidated == true`).
  2. Отсутствует сохранённый checkpoint в `cdc-checkpoints` (холодный старт или утеря топика `cdc-checkpoints`): если слота нет — создаёт слот и дочитывает любые уже записанные в `messages_partitioned` строки (при пустой таблице тихо фиксирует стартовый checkpoint без ложного инкремента `outbox_partition_auto_recoveries_total`); если живой неинвалидированный слот уже существует — сохраняет его позицию и также сверяет `messages_partitioned`.
  3. Сменился `system_identifier` или WAL `timeline` primary PostgreSQL относительно сохранённого в `cdc-checkpoints`.
  4. Есть сохранённый checkpoint, но слот отсутствует на primary.
  5. Есть сохранённый checkpoint, но у слота пустой `confirmed_flush_lsn` или `confirmed_flush_lsn > checkpoint.Lsn`.

**Обновление PostgreSQL (pg_upgrade, dump/restore).** Оба пути приводят в кластер, созданный заново `initdb`, — с другим `system_identifier`, поэтому старт после обновления попадает в условие 3: слот пересоздаётся (перенесённый pg_upgrade — тоже), а нижняя граница по реестру не вычисляется (она имеет смысл только при совпадении `system_identifier` и timeline) — перечитываются **все** оставшиеся строки `messages_partitioned`. Уже доставленные до обновления строки уходят повторно (дубликаты допустимы), недоставленные — доставляются: потери нет, пока их страховочные строки не удалены обслуживанием партиций. Предусловия pg_upgrade и порядок шагов — AGENTS.md «Порядок обновления PostgreSQL»; репетиция — интеграционные тесты `DumpRestore_PartitionMode_…`, `PgUpgrade_MigratedSlot_…`, `PgUpgrade_UndeliveredBacklog_…`.

### Шаги восстановления (`PartitionRecoveryService`)

```mermaid
flowchart TD
    R0["0. Под pg_advisory_lock на закреплённом соединении к primary
Fencing через Kafka: записать маркер 0/1 (previousState — в памяти)"]
    R1["1. На том же соединении удалить битый слот (если пересоздаём)
pg_drop_replication_slot"]
    R2["2. На том же соединении создать failover-слот (CommandTimeout=0)
failover=true -> получить LSN_A"]
    R3["3. На ТОМ ЖЕ закреплённом соединении открыть REPEATABLE READ READ ONLY
idle_in_transaction_session_timeout = 0 (advisory lock остаётся активным)"]
    R4["4. Вычислить точную нижнюю границу по реестру
При совпадении system_identifier и timeline:
SELECT min(hour_start) FROM partition_registry
WHERE sealed_lsn IS NULL OR sealed_timeline <> tl OR sealed_lsn > checkpoint.Lsn"]
    R5["5. Дочитать строки keyset-пачками (RecoveryBatchSize)
WHERE created_at >= $1 AND (created_at, id) > ($1, $2)
Курсор БД закрывается до коммита каждой пачки в Kafka"]
    R6["6. Каждую пачку отправить в Kafka (acks=all)
BeginTransaction под fencing-хендлером; битые headers -> пропуск (ERROR + outbox_skipped_messages_total)"]
    R7["7. На закреплённом соединении проверить primary, !IsInvalidated и confirmed_flush <= LSN_A,
записать CheckpointState(LSN_A, systemId, timeline) в cdc-checkpoints"]
    R8["8. Освободить advisory lock и перейти на штатный WAL-стрим с LSN_A
+ OutboxPartitionMaintenanceWorker"]

    R0 --> R1
    R1 --> R2
    R2 --> R3
    R3 --> R4
    R4 --> R5
    R5 --> R6
    R6 --> R7
    R7 --> R8
```

### Почему нет потерь даже на длинных транзакциях и при падении посреди восстановления

- **Нет эвристики по часам:** нижняя граница читается строго по `outbox.partition_registry` (`sealed_lsn IS NULL OR sealed_lsn > checkpoint.Lsn`). Даже транзакция длительностью 20 минут, записанная с более ранним `created_at` внутри незапечатанной (или запечатанной после `checkpoint.Lsn`) партиции, гарантированно попадёт в выборку.
- **Нет дыры между таблицей и WAL:** снапшот `REPEATABLE READ` (`LSN_B`) открывается строго **после** создания нового слота (`LSN_A`). Любая транзакция, закоммитившаяся до `LSN_A`, видна в снапшоте; любая транзакция после `LSN_A` придёт из нового WAL-слота.
- **Нет 30-секундного таймаута курсора и бесконечных дублей:** keyset-пагинация закрывает `NpgsqlDataReader` перед коммитом каждой пачки в Kafka (оставаясь внутри одного `REPEATABLE READ` снапшота), а сообщения с некорректными `headers` пропускаются до `BeginTransaction` (ERROR-лог и `outbox_skipped_messages_total{reason="headers"}`), не прерывая восстановления.
- **Безопасность при падении прямо посреди восстановления (включая PITR с `C > A` и пустой `cdc-checkpoints`):**
  - перед операциями со слотом всегда фиксируется маркер `0/1` в `cdc-checkpoints` (предыдущий checkpoint `previousState` хранится в памяти только для вычисления нижней границы `min(hour_start)`) — если под упадёт посреди дочитки, следующий лидер увидит `confirmed_flush (LSN_A) > 0/1` и гарантированно доведёт восстановление до конца, даже если после PITR старый checkpoint `C` был выше `LSN_A`;
  - `OutboxPartitionMaintenanceWorker` запускается **только после** успешного `OutboxStartupChecks`, поэтому во время восстановления ни одна партиция не может быть удалена.

---

## 5. Безопасное включение (opt-in) и область применимости

> **Ограничение топологии (1 БД = 1 outbox-поток):** текущая схема страховочных партиций (`outbox.messages_partitioned` и `outbox.partition_registry`) рассчитана на один outbox-поток (один слот и один `WalMessagePrefix`) на базу данных. Если в одной БД работают несколько независимых outbox-сервисов с разными `WalMessagePrefix` и слотами, `CdcOutbox:Partitions:Enabled` должен оставаться `false` (либо потоки должны быть изолированы по отдельным БД/схемам): иначе один слот может удалить общую партицию, нужную отстающему слоту, либо вычитать при восстановлении события чужого префикса. Поддержка multi-stream в общей таблице — отдельная задача вне рамок текущего PR.

1. Примените идемпотентный скрипт [05-partition-backup.sql](infrastructure/postgres/init/05-partition-backup.sql) после `04-wal-messages.sql` (на стенде `docker-compose.yml` выполняет его автоматически в `init-db`).
2. Переведите пишущую сторону (`sys_writer`) на дублирующую запись: `outbox.publish_message(..., p_write_to_table => true)` либо батч `INSERT INTO outbox.messages_partitioned ... ON CONFLICT DO NOTHING` + `SELECT outbox.emit_frame($1, $2)` в одной транзакции (в тестовом стенде `Writer` — `WRITER__DEFAULTS__WRITEBACKUPTABLE=true`; отсутствие колонок арбитра в `ON CONFLICT DO NOTHING` не требует права `SELECT` для `sys_writer`).
3. После включения двойной записи на всех писателях включите `CdcOutbox:Partitions:Enabled = true` (по умолчанию в коде `false` для безопасного rolling upgrade; в `docker-compose.yml` уже выставлено `true`). Подробности настроек и метрик — в [CONFIGURATION.md](CONFIGURATION.md) и [METRICS.md](METRICS.md).
