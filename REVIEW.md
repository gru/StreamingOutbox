# Карта чтения кода outbox-сервиса

Порядок чтения: сверху вниз по управлению, затем по потоку данных — точка входа и DI-инвентаризация → оболочка лидерства → конвейер → публикация и контрольные точки → жизненный цикл старта.

**Главный инвариант:** ни checkpoint, ни подтверждение LSN слота никогда не опережают подтверждённую Kafka-доставку; всё остальное — следствия этого.

## 1. Точка входа и состав

- `src/CdcOutbox.Host/Program.cs` — ASP-часть (health checks, `/metrics`), `ShutdownTimeout`, вызов `AddCdcOutbox`.
- `src/CdcOutbox.Core/CdcOutboxServiceCollectionExtensions.cs` — **главная карта кода**: вся DI-регистрация в одном методе; выписать, кто singleton, кто scoped (период лидерства), какие интерфейсы во что резолвятся — инвентарь для всех следующих пунктов.
- `src/CdcOutbox.Core/Configuration/` — options-классы: пути секций, DataAnnotations-валидация, валидатор строки подключения.

## 2. Оболочка лидерства

Порядок: `LeadershipArbiter` → `LeadershipCoordinator` → `Fencing` → `LeadershipLostException`.

- `src/CdcOutbox.Core/Redundancy/LeadershipArbiter.cs` — единственный hosted-сервис; контрольная consumer group `cdc-outbox-<slot>` на `cdc-checkpoints`; session 15 с / poll 1 с всегда.
- `src/CdcOutbox.Core/Redundancy/LeadershipCoordinator.cs` — машина состояний: назначение партиции → `RegisterFailover` → `InitTransactions` **только** при лидерстве → стартовые проверки → цикл доставки в собственном DI-скоупе → `is_active=1`; кто создаёт и dispose'ит скоуп.
- `src/CdcOutbox.Core/Redundancy/Fencing.cs` — распознавание fencing-ошибок клиента по коду: `Local_Fenced` (им клиент отвечает на реальный fencing) и брокерские `ProducerFenced`/`InvalidProducerEpoch`/`InvalidProducerIdMapping`; в .NET-клиенте это всё `KafkaException` без отдельного типа, матчинг по кодам — самое хрупкое место. Проверяется интеграционными тестами на реальном fencing (`FencingTests`, `TransactionalProducerTests`); контракт — AGENTS.md «Версии и контракты» → «Fencing-ошибки клиента».
- Пути выхода: отзыв партиций vs терминальная ошибка vs восстановимая с backoff — три разные судьбы хоста. Четвёртый — перезапуск срока с удержанием лидерства и свежим скоупом: `SlotRecoveryRequiredException` (слот), `ProducerRecoveryRequiredException` (продюсер непригоден: незавершённый откат или отказ открытия транзакции без fencing) и `LeadershipLostException` в цикле доставки, пока партиция контрольной группы удерживается (после отзыва — standby; на старте срока — standby без перезапуска) — контракт в AGENTS.md «Fencing-ошибки клиента».
- Терминальная ошибка среды на старте срока: `InitTransactions` отклонён с `InvalidTransactionTimeout` — вычисленный `transaction.timeout.ms` выше `transaction.max.timeout.ms` окружения; `StartupCheckException` → `Fatal`, без повторов — контракт в AGENTS.md «Fencing-ошибки клиента» → «Предел таймаута транзакции окружения».

## 3. Ядро конвейера

Порядок: `OutboxProcessor` → `ReplicationProgress` → `IOutboxSlotReader`/`OutboxSlotReader` → `OutboxHeartbeatEmitter` → `WalOutboxFrameCodec` → `OutboxMessage` → `MalformedMessageHandler`.

- `src/CdcOutbox.Core/Processing/OutboxProcessor.cs` — bounded-канал (`QueueCapacity`) как backpressure; сбой публикации отменяет чтение связанным CTS — смотреть на утечку незаблюдаемых задач.
- `src/CdcOutbox.Core/Processing/ReplicationProgress.cs` — монотонность `MarkRead`/`MarkDelivered`/`MarkCheckpointed` (Interlocked-max); `MarkDelivered` — по максимальному LSN доставленного префикса батча: позиция не заходит за первое сбойное сообщение (события и heartbeat — одно правило), доставленный хвост после сбоя позицию не двигает — её продвинет следующее сообщение или heartbeat.
- `src/CdcOutbox.Core/Replication/OutboxSlotReader.cs` — буферизация до `CommitMessage` (LSN коммита известен только там); декодируются только транзакционные логические WAL-сообщения с префиксом `WalMessagePrefix`, сообщения с префиксом heartbeat (`<WalMessagePrefix>-heartbeat-<slot>`) становятся `OutboxMessage` с признаком `IsHeartbeat` — тем же путём до канала, данные каждого сообщения вычитываются из стрима полностью, прочие пропускаются; дефект кадра OBX — пропуск через `MalformedMessageHandler` без прерывания сессии, транзакция только из дефектных кадров — маркер позиции в канал; graceful stop — разрыв стрима **после** завершающего handshake (грабля Npgsql: `SendStatusUpdate` работает только пока операция репликации активна).
- `src/CdcOutbox.Core/Replication/OutboxHeartbeatEmitter.cs` — отправка heartbeat: параллельный цикл сессии чтения, таймер → `pg_logical_emit_message(true, …)` с префиксом `<WalMessagePrefix>-heartbeat-<slot>` (формула — `Prefix`) соединением без пула (каждый heartbeat — к текущему primary); неудача — WARNING и повтор через интервал.
- `src/CdcOutbox.Core/Replication/ReadingIssue.cs` — классификация ошибок чтения: терминальная только инвалидированный слот, остальное транзиентное.
- `src/CdcOutbox.Core/Replication/WalOutboxFrameCodec.cs` — кодек кадра OBX v1 (big-endian, поля с int32-длиной); на сообщение аллоцируются только `OutboxMessage`, строки UTF-8 и байты Key/Body; любой дефект кадра — `FormatException`; декодирование атомарно — при ошибке буфер вызывающего остаётся прежним.
- `src/CdcOutbox.Core/OutboxMessage.cs` — внутреннее представление сообщения outbox (поля кадра; `IsHeartbeat` и маркер позиции — сообщения «только позиция», не публикуются в Kafka).
- `src/CdcOutbox.Core/Processing/MalformedMessageHandler.cs` — единая обработка некорректных данных: ERROR-лог и `outbox_skipped_messages_total{slot, reason}`; вызывают читатель (кадр OBX) и публикатор (`headers` — из WAL и из страховочных партиций).

## 4. Публикация и контрольные точки

Порядок: `OutboxPublisher` → `OutboxProducerConfig` → `CheckpointStore` → `LsnText`.

- `src/CdcOutbox.Core/Kafka/OutboxPublisher.cs` — батч ≤ `BatchSize`, один батч in-flight; delivery-репорт — момент метрик; провал → упорядоченная in-memory retry-очередь, дренируется первой; headers — JSON-объект строк; битые → пропуск через `MalformedMessageHandler` до открытия транзакции (сообщение, нёсшее LSN своей транзакции, становится маркером позиции); отказ `BeginTransaction` без fencing и неудачный откат без fencing — `ProducerRecoveryRequiredException` (в простое и в финальном сохранении — тоже).
- Единый последовательный цикл транзакций: `BeginTransaction` → produce → delivery-репорты → (каденс истёк) checkpoint-запись в той же транзакции → `Commit`; частичный сбой — доставленная часть commit'ится, водяной знак — до первого сбоя. Heartbeat — через тот же цикл без produce: считается доставленным; батч только из heartbeat'ов при неистёкшем каденсе Kafka-транзакцию не открывает — позицию записывает checkpoint-only транзакция простоя.
- `src/CdcOutbox.Core/Kafka/OutboxProducerConfig.cs` — `transactional.id = cdc-outbox-<slot>`, `transaction.timeout.ms = 2 × DeliveryTimeoutMs + 180 000` (бюджет худшего случая батча плюс запас), `HeartbeatIntervalMs = SessionTimeoutMs / 3`, mTLS из X509Store по thumbprint.
- `src/CdcOutbox.Core/Kafka/CheckpointStore.cs` — ключ = слот, партиция 0; `ReadLatest` — assign-only консюмер с `read_committed`: записи прерванных транзакций невидимы; отказ `BeginTransaction` без fencing и неудачный откат без fencing в `SaveTransactionAsync` — `ProducerRecoveryRequiredException`, fencing уходит вызывающему сырым.
- `src/CdcOutbox.Core/Replication/LsnText.cs` — Format/TryParse «X/Y».

## 5. Жизненный цикл старта

Порядок: `IOutboxStartupChecks` → `OutboxStartupChecks` → `OutboxSlotProvisioner` → `PublicationVerifier` + `CheckpointTopicVerifier` → `CheckpointReconciler`.

- `src/CdcOutbox.Core/Processing/OutboxStartupChecks.cs` — порядок в `RunAllAsync` (выполняет только лидер): верификация topic → чтение checkpoint → согласование **до** создания слота → предохранитель `pg_is_in_recovery` → идемпотентное обеспечение слота → publication.
- `src/CdcOutbox.Core/Replication/OutboxSlotProvisioner.cs` — создание (pgoutput, failover=true) vs существующий (плагин жёстко, failover → WARN); гонка параллельного создания 42710 → перевалидация.
- `src/CdcOutbox.Core/Replication/PublicationVerifier.cs` + `src/CdcOutbox.Core/Kafka/CheckpointTopicVerifier.cs` — существование publication (состав не проверяется — источник событий логические сообщения); наличие topic по имени.
- `src/CdcOutbox.Core/Processing/CheckpointReconciler.cs` — «пересоздание запрещено», пустой `confirmed_flush`, опережение checkpoint'ом → WARN и продолжение.
- Терминальные расхождения → `StartupCheckException` → остановка хоста — пройти каждый путь.
