using System.Buffers;
using System.Globalization;
using System.Threading.Channels;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Processing;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using Npgsql.Replication;
using Npgsql.Replication.PgOutput;
using Npgsql.Replication.PgOutput.Messages;
using NpgsqlTypes;

namespace CdcOutbox.Core.Replication;

/// <summary>
/// Читает слот логической репликации и записывает сообщения outbox в канал.
/// </summary>
public sealed class OutboxSlotReader(
    IOptions<PostgresOptions> postgresOptions,
    IOptions<ReplicationOptions> replicationOptions,
    IOptions<OutboxStorageOptions> storageOptions,
    IOptions<ProcessorOptions> processorOptions,
    OutboxHeartbeatEmitter heartbeat,
    ReplicationProgress progress,
    TimeProvider timeProvider,
    OutboxMetrics metrics,
    MalformedMessageHandler malformed,
    ILogger<OutboxSlotReader> logger) : IOutboxSlotReader
{
    private readonly string _connectionString = postgresOptions.Value.ConnectionString;
    private readonly string _slotName = replicationOptions.Value.SlotName;
    private readonly string _publicationName = replicationOptions.Value.PublicationName;
    private readonly string _walMessagePrefix = storageOptions.Value.WalMessagePrefix.Trim();
    private readonly string _heartbeatPrefix = OutboxHeartbeatEmitter.Prefix(storageOptions.Value.WalMessagePrefix, replicationOptions.Value.SlotName);
    private readonly TimeSpan _flushInterval = TimeSpan.FromSeconds(processorOptions.Value.CheckpointIntervalSeconds);
    private readonly TimeSpan _finalCheckpointWait = TimeSpan.FromSeconds(processorOptions.Value.FinalCheckpointWaitSeconds);

    /// <inheritdoc />
    public async Task ReadAsync(ChannelWriter<OutboxMessage> output, CancellationToken cancellationToken)
    {
        await using var connection = new LogicalReplicationConnection(_connectionString);
        await connection.Open(cancellationToken);

        // Проверяем system_identifier и WAL timeline прямо на соединении репликации (IDENTIFY_SYSTEM) до StartReplication:
        // при переключении маршрута на другой кластер или смене ветки WAL (нестрогий failover/PITR) перезапускаем срок.
        if (progress.Identity is { } expected)
        {
            var identity = await connection.IdentifySystem(cancellationToken);
            if (ulong.TryParse(identity.SystemId, NumberStyles.None, CultureInfo.InvariantCulture, out var rawSystemId))
            {
                var liveSystemIdentifier = unchecked((long)rawSystemId);
                if (liveSystemIdentifier != expected.SystemIdentifier)
                {
                    throw new SlotRecoveryRequiredException(
                        $"Сменился system_identifier кластера на соединении репликации " +
                        $"(ожидалось {expected.SystemIdentifier}, фактически {liveSystemIdentifier}) — требуется перезапуск срока.");
                }
            }

            var liveTimeline = unchecked((int)identity.Timeline);
            if (liveTimeline != expected.Timeline)
            {
                throw new SlotRecoveryRequiredException(
                    $"Сменился WAL timeline на соединении репликации " +
                    $"(ожидалось {expected.Timeline}, фактически {liveTimeline}) — требуется перезапуск срока.");
            }
        }

        var slot = new PgOutputReplicationSlot(_slotName);
        var options = new PgOutputReplicationOptions(_publicationName, PgOutputProtocolVersion.V1, messages: true);

        // отдельный CancellationToken для graceful остановки репликации с flush чекпоинтов в kafka
        using var streamCts = new CancellationTokenSource();
        var stream = connection.StartReplication(slot, options, streamCts.Token);

        // подтверждение позиции слота — параллельный цикл на этом же соединении
        using var flushCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var flushing = FlushCheckpointAsync(connection, flushCts.Token);

        var transactionMessages = new List<OutboxMessage>();
        var skippedFrames = 0;
        var stopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var stopRegistration = cancellationToken.Register(
            static state => ((TaskCompletionSource)state!).TrySetResult(),
            stopped);

        await using var enumerator = stream.GetAsyncEnumerator(streamCts.Token);

        // heartbeat — параллельный цикл сессии: продвигает позицию слота в простое
        using var heartbeatCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var beating = heartbeat.RunAsync(heartbeatCts.Token);

        try
        {
            while (true)
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    // стоп до запроса следующего сообщения: операция репликации активна
                    await StopGracefullyAsync(output, connection);
                    break;
                }

                var moving = enumerator.MoveNextAsync().AsTask();
                var completed = await Task.WhenAny(moving, stopped.Task);
                if (completed != moving)
                {
                    // graceful shutdown: сначала завершающий handshake
                    // при живой операции, затем разрыв стрима
                    await StopGracefullyAsync(output, connection);
                    await streamCts.CancelAsync();
                    // разрыв стрима после завершающего handshake: операцию останавливаем мы,
                    // ошибка отмены ожидаема и наружу не пробрасывается
                    await SwallowAsync(moving);
                    break;
                }

                if (!await moving)
                {
                    break;
                }

                var message = enumerator.Current;
                // прочитанная позиция WAL — от неё считается отставание checkpoint
                progress.MarkRead((ulong)message.WalEnd);
                switch (message)
                {
                    case LogicalDecodingMessage logical:
                        if (await ReadLogicalMessageAsync(logical, transactionMessages, cancellationToken))
                        {
                            skippedFrames++;
                        }

                        break;
                    case BeginMessage:
                        // новая транзакция: её сообщения буферизуются до Commit
                        transactionMessages.Clear();
                        skippedFrames = 0;
                        break;
                    case CommitMessage commit:
                        await HandleCommitAsync(commit, transactionMessages, skippedFrames, output, cancellationToken);
                        break;
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // отмена внутри обработки сообщения: итератор приостановлен на yield,
            // операция репликации ещё активна — тот же завершающий handshake
            await StopGracefullyAsync(output, connection);
        }
        finally
        {
            await flushCts.CancelAsync();
            // сбой фонового цикла (подтверждение позиции) не должен
            // маскировать результат чтения, а позицию дошлёт следующая сессия
            await SwallowAsync(flushing);

            // heartbeat живёт вместе с сессией чтения
            await heartbeatCts.CancelAsync();
            await SwallowAsync(beating);
        }
    }

    internal static ReadingIssue FindReadingIssue(Exception exception) => exception switch
    {
        PostgresException { SqlState: PostgresErrorCodes.UndefinedObject } =>
            new(ReadingIssueKind.SlotMissing, "Слот отсутствует или удалён (SQLSTATE 42704) — автопересоздание запрещено: пересоздание с текущей позиции потеряет непрочитанный WAL. Продолжаю попытки: слот может появиться после смены primary или вмешательства оператора."),
        PostgresException { SqlState: "55006" } postgresException =>
            new(ReadingIssueKind.Retryable, $"Слот занят другим консюмером (SQLSTATE 55006: {postgresException.MessageText}) — повторное подключение после паузы."),
        PostgresException { SqlState: PostgresErrorCodes.ReadOnlySqlTransaction } =>
            new(ReadingIssueKind.Retryable, "Подключение попало на read-only узел (SQLSTATE 25006) — повтор после переключения primary."),
        PostgresException postgresException when IsSlotInvalidated(postgresException) =>
            new(ReadingIssueKind.SlotInvalidated, $"Слот инвалидирован сервером (SQLSTATE {postgresException.SqlState}: {postgresException.MessageText}) — WAL утерян, чтение невозможно."),
        PostgresException postgresException =>
            new(ReadingIssueKind.Retryable, $"PostgreSQL отклонил сессию репликации (SQLSTATE {postgresException.SqlState}: {postgresException.MessageText})."),
        NpgsqlException or IOException =>
            new(ReadingIssueKind.Retryable, "Сетевая ошибка или недоступность PostgreSQL — повторное подключение после паузы."),
        _ => new(ReadingIssueKind.Retryable, "Неожиданная ошибка чтения слота."),
    };

    internal static bool IsOutboxFrame(byte flags, string prefix, string walMessagePrefix) =>
        flags == 1 && string.Equals(prefix, walMessagePrefix, StringComparison.Ordinal);

    internal static bool IsHeartbeat(byte flags, string prefix, string heartbeatPrefix) =>
        flags == 1 && string.Equals(prefix, heartbeatPrefix, StringComparison.Ordinal);

    private async Task HandleCommitAsync(
        CommitMessage commit,
        List<OutboxMessage> transactionMessages,
        int skippedFrames,
        ChannelWriter<OutboxMessage> output,
        CancellationToken cancellationToken)
    {
        var positionMarker = transactionMessages.Count == 0 && skippedFrames > 0;
        if (positionMarker)
        {
            // транзакция только из пропущенных кадров: позицию двигает маркер
            transactionMessages.Add(OutboxMessage.CreatePositionMarker());
        }

        if (transactionMessages.Count > 0)
        {
            // LSN конца транзакции известен только в Commit — штамп последнему сообщению
            transactionMessages[^1].TransactionEndLsn = (ulong)commit.TransactionEndLsn;

            // запись пачки: заполненный канал останавливает чтение — backpressure
            var events = 0;
            foreach (var buffered in transactionMessages)
            {
                await output.WriteAsync(buffered, cancellationToken);
                if (buffered.CarriesPositionOnly)
                {
                    continue;
                }

                metrics.RegisterReadMessage();
                events++;
            }

            if (events > 0)
            {
                logger.LogInformation(
                    "Транзакция {CommitLsn}: декодировано {MessageCount} outbox-сообщений.",
                    commit.TransactionEndLsn,
                    events);
            }
            else if (transactionMessages.Any(buffered => buffered.IsHeartbeat))
            {
                logger.LogDebug("Транзакция {CommitLsn}: heartbeat.", commit.TransactionEndLsn);
            }

            if (positionMarker)
            {
                logger.LogDebug(
                    "Транзакция {CommitLsn}: маркер позиции — пропущено кадров {SkippedFrames}.",
                    commit.TransactionEndLsn,
                    skippedFrames);
            }

            transactionMessages.Clear();
        }

        metrics.TouchIteration();
    }

    private async Task StopGracefullyAsync(ChannelWriter<OutboxMessage> output, LogicalReplicationConnection connection)
    {
        // канал завершает единственный писатель — публикатор дренирует хвост
        // и сохраняет финальный checkpoint, не дожидаясь процессора
        output.TryComplete();
        await WaitForFinalCheckpointAsync();
        await SendFinalStatusUpdateAsync(connection);
    }

    private async Task WaitForFinalCheckpointAsync()
    {
        var deadline = timeProvider.GetUtcNow() + _finalCheckpointWait;
        while (progress.CheckpointedPosition < progress.DeliveredPosition)
        {
            var remaining = deadline - timeProvider.GetUtcNow();
            if (remaining <= TimeSpan.Zero)
            {
                logger.LogWarning(
                    "Финальный checkpoint не сохранён за {WaitSeconds} с — подтверждаю серверу последнюю сохранённую позицию {Lsn}.",
                    _finalCheckpointWait.TotalSeconds,
                    LsnText.Format(progress.CheckpointedPosition));
                return;
            }

            // сигнал освобождается сохранением checkpoint; выход — по условию или таймауту
            await progress.WaitForCheckpointAsync(remaining, CancellationToken.None);
        }
    }

    private async Task SendFinalStatusUpdateAsync(LogicalReplicationConnection connection)
    {
        var target = progress.CheckpointedPosition;
        if (target == 0UL)
        {
            return;
        }

        try
        {
            connection.SetReplicationStatus(new NpgsqlLogSequenceNumber(target));
            await connection.SendStatusUpdate(CancellationToken.None);
        }
        catch (Exception exception)
        {
            logger.LogWarning(
                exception,
                "Финальное подтверждение позиции {Lsn} не доставлено серверу — при следующем старте сработает защита согласования checkpoint и слота.",
                LsnText.Format(target));
        }
    }

    // цикл подтверждения позиции слота: отправляет серверу LSN после каждого сохранённого checkpoint
    private async Task FlushCheckpointAsync(LogicalReplicationConnection connection, CancellationToken cancellationToken)
    {
        // последняя позиция, отправленная серверу в этой сессии
        var lastSent = 0UL;
        while (!cancellationToken.IsCancellationRequested)
        {
            // сигнал нового checkpoint или тик интервала
            bool checkpointed;
            try
            {
                checkpointed = await progress.WaitForCheckpointAsync(_flushInterval, cancellationToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }

            var target = progress.CheckpointedPosition;
            if (checkpointed && target > lastSent)
            {
                try
                {
                    // двигаем подтверждённую позицию слота: сам Npgsql выталкивает только received
                    connection.SetReplicationStatus(new NpgsqlLogSequenceNumber(target));
                    await connection.SendStatusUpdate(CancellationToken.None);
                    lastSent = target;
                }
                catch (Exception exception)
                {
                    logger.LogDebug(
                        exception,
                        "Отправка подтверждения позиции {Lsn} не прошла: позиция уйдёт следующим обновлением статуса.",
                        LsnText.Format(target));
                }
            }

            RefreshCheckpointMetrics();
        }
    }

    private void RefreshCheckpointMetrics()
    {
        if (progress.LastCheckpointAtUtc is { } checkpointedAt)
        {
            metrics.SetCheckpointAge(timeProvider.GetUtcNow().UtcDateTime - checkpointedAt);
        }

        metrics.SetCheckpointLagBytes((long)(progress.ReadPosition - progress.CheckpointedPosition));
    }

    private static async Task SwallowAsync(Task background)
    {
        try
        {
            await background;
        }
        catch (Exception)
        {
            // гасим ошибку фоновой задачи: наружу должен выйти результат чтения
        }
    }

    // возвращает true, когда кадр outbox пропущен из-за ошибки формата
    private async Task<bool> ReadLogicalMessageAsync(
        LogicalDecodingMessage logical,
        List<OutboxMessage> transactionMessages,
        CancellationToken cancellationToken)
    {
        var shouldDecode = IsOutboxFrame(logical.Flags, logical.Prefix, _walMessagePrefix);
        var isHeartbeat = IsHeartbeat(logical.Flags, logical.Prefix, _heartbeatPrefix);

        // данные LogicalDecodingMessage всегда необходимо полностью вычитать из стрима Npgsql,
        // иначе непрочитанные байты сломают разбор последующих сообщений протокола репликации
        var stream = logical.Data;
        var length = checked((int)(stream.Length - stream.Position));
        if (length == 0)
        {
            if (shouldDecode)
            {
                return !TryDecodeFrame(ReadOnlySpan<byte>.Empty, transactionMessages, logical);
            }

            AddHeartbeat(isHeartbeat, transactionMessages);
            return false;
        }

        var buffer = ArrayPool<byte>.Shared.Rent(length);
        try
        {
            var memory = buffer.AsMemory(0, length);
            await stream.ReadExactlyAsync(memory, cancellationToken);

            if (shouldDecode)
            {
                return !TryDecodeFrame(memory.Span, transactionMessages, logical);
            }

            AddHeartbeat(isHeartbeat, transactionMessages);
            return false;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    // кадр с ошибкой формата пропускается
    private bool TryDecodeFrame(ReadOnlySpan<byte> frame, List<OutboxMessage> transactionMessages, LogicalDecodingMessage logical)
    {
        try
        {
            WalOutboxFrameCodec.Decode(frame, transactionMessages);
            return true;
        }
        catch (FormatException exception)
        {
            malformed.Skip(
                MalformedMessageKind.Frame,
                exception,
                $"кадр OBX в позиции {LsnText.Format((ulong)logical.WalStart)}, байт {frame.Length}");
            return false;
        }
    }

    private static void AddHeartbeat(bool isHeartbeat, List<OutboxMessage> transactionMessages)
    {
        if (isHeartbeat)
        {
            transactionMessages.Add(OutboxHeartbeatEmitter.CreateMessage());
        }
    }

    private static bool IsSlotInvalidated(PostgresException exception) =>
        exception.MessageText.Contains("invalidated", StringComparison.OrdinalIgnoreCase) ||
        exception.MessageText.Contains("can no longer get changes", StringComparison.OrdinalIgnoreCase);
}
