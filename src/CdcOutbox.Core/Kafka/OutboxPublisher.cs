using System.Diagnostics;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Processing;
using CdcOutbox.Core.Redundancy;
using CdcOutbox.Core.Replication;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace CdcOutbox.Core.Kafka;

/// <summary>
/// Публикатор outbox-сообщений в Kafka: события и checkpoint-записи
/// фиксируются транзакциями (<see cref="LeadershipLostException"/> — потеря лидерства).
/// </summary>
public sealed class OutboxPublisher(
    IProducer<byte[], byte[]> producer,
    IOptions<ProcessorOptions> processorOptions,
    TimeProvider timeProvider,
    OutboxMetrics metrics,
    ReplicationProgress progress,
    CheckpointStore checkpointStore,
    MalformedMessageHandler malformed,
    ILogger<OutboxPublisher> logger)
{
    private const string WalSource = "из WAL";
    private const string PartitionSource = "из страховочной партиции";

    private readonly int _batchSize = processorOptions.Value.BatchSize;
    private readonly TimeSpan _retryDelay = TimeSpan.FromSeconds(processorOptions.Value.RetryDelaySeconds);
    private readonly TimeSpan _maxRetryDelay = TimeSpan.FromSeconds(processorOptions.Value.MaxRetryDelaySeconds);
    private readonly TimeSpan _checkpointInterval = TimeSpan.FromSeconds(processorOptions.Value.CheckpointIntervalSeconds);

    private DateTimeOffset? _lastCheckpointAt;

    /// <summary>
    /// Публиковать сообщения из канала до его завершения или отмены.
    /// </summary>
    /// <param name="input">Читатель канала сообщений.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    /// <returns>Задача публикации.</returns>
    public async Task PublishAsync(ChannelReader<OutboxMessage> input, CancellationToken cancellationToken)
    {
        var retry = new Queue<OutboxMessage>();
        var publishBackoff = new RetryBackoff(_retryDelay, _maxRetryDelay);
        var checkpointBackoff = new RetryBackoff(_retryDelay, _maxRetryDelay);
        var producerUsable = true;
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    if (!await CycleAsync(input, retry, checkpointBackoff, cancellationToken))
                    {
                        break;
                    }

                    publishBackoff.Reset();
                }
                catch (LeadershipLostException)
                {
                    // сработал fencing продюсера: ретраи бессмысленны, доставка останавливается
                    producerUsable = false;
                    throw;
                }
                catch (ProducerRecoveryRequiredException exception)
                {
                    // продюсер непригоден: повторять на нём нечего, финальный checkpoint невозможен
                    producerUsable = false;
                    metrics.RegisterError();
                    logger.LogError(exception.TransactionError ?? exception, "Публикация остановлена: {Reason}", exception.Message);
                    throw;
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }
                catch (ChannelClosedException)
                {
                    break;
                }
                catch (Exception exception)
                {
                    metrics.RegisterError();
                    var delay = publishBackoff.NextDelay();
                    logger.LogError(
                        exception,
                        "Публикация прервана: повтор через {DelaySeconds} с.",
                        delay.TotalSeconds);
                    try
                    {
                        await Task.Delay(delay, cancellationToken);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }
                }
            }
        }
        finally
        {
            if (producerUsable)
            {
                await SaveFinalCheckpointAsync();
            }
        }
    }

    /// <summary>
    /// Опубликовать пачку сообщений, дочитанных из страховочных партиций при авто-восстановлении;
    /// сообщения с некорректными заголовками пропускаются.
    /// </summary>
    /// <param name="messages">Сообщения, прочитанные из страховочных партиций.</param>
    /// <param name="cancellationToken">Токен остановки.</param>
    /// <returns>Число опубликованных сообщений.</returns>
    public async Task<int> PublishRecoveryBatchAsync(
        IReadOnlyList<OutboxMessage> messages,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(messages);

        var batch = new List<PendingMessage>(messages.Count);
        foreach (var message in messages)
        {
            if (TryParseHeaders(message, PartitionSource, out var headers))
            {
                batch.Add(new PendingMessage(message) { Headers = headers });
            }
        }

        if (batch.Count == 0)
        {
            return 0;
        }

        OpenTransaction("Открытие транзакции публикации пачки восстановления отклонено: сработал fencing продюсера — лидерство потеряно.");

        var pendingDecremented = new bool[batch.Count];
        var latencies = new double[batch.Count];
        var ages = new double[batch.Count];
        try
        {
            foreach (var pending in batch)
            {
                var kafkaMessage = new Message<byte[], byte[]>
                {
                    Key = pending.Message.Key,
                    Value = pending.Message.Body,
                    Headers = pending.Headers,
                    Timestamp = new Timestamp(pending.Message.CreatedAt, TimestampType.CreateTime),
                };
                pending.StartedTicks = Stopwatch.GetTimestamp();
                metrics.AdjustPendingEvents(1);
                try
                {
                    pending.Delivery = pending.Message.Partition is { } partition
                        ? producer.ProduceAsync(
                            new TopicPartition(pending.Message.Topic, new Partition(partition)),
                            kafkaMessage,
                            cancellationToken)
                        : producer.ProduceAsync(pending.Message.Topic, kafkaMessage, cancellationToken);
                }
                catch (Exception)
                {
                    metrics.AdjustPendingEvents(-1);
                    throw;
                }
            }

            for (var i = 0; i < batch.Count; i++)
            {
                var pending = batch[i];
                try
                {
                    await pending.Delivery!;
                }
                finally
                {
                    metrics.AdjustPendingEvents(-1);
                    pendingDecremented[i] = true;
                }

                latencies[i] = Stopwatch.GetElapsedTime(pending.StartedTicks).TotalSeconds;
                ages[i] = AgeSeconds(pending.Message.CreatedAt, timeProvider.GetUtcNow().UtcDateTime);
            }

            producer.CommitTransaction(OutboxProducerConfig.TransactionOperationTimeout);
        }
        catch (Exception exception)
        {
            ReleasePendingCounters(batch, pendingDecremented);
            if (TryAbortAndFindFencing(exception) is { } fenced)
            {
                throw new LeadershipLostException(
                    "Публикация пачки восстановления отклонена: сработал fencing продюсера — лидерство потеряно.",
                    fenced);
            }

            throw;
        }

        for (var i = 0; i < batch.Count; i++)
        {
            metrics.RegisterSentMessage();
            metrics.ObservePublishLatency(latencies[i]);
            metrics.ObserveMessageAge(ages[i]);
        }

        return batch.Count;
    }

    /// <summary>
    /// Один такт цикла публикации; false — канал завершён и очередь повторов пуста.
    /// </summary>
    private async Task<bool> CycleAsync(
        ChannelReader<OutboxMessage> input,
        Queue<OutboxMessage> retry,
        RetryBackoff checkpointBackoff,
        CancellationToken cancellationToken)
    {
        var batch = new List<PendingMessage>(_batchSize);
        if (retry.Count > 0)
        {
            // повторы раньше новых: старшие сообщения не обгоняются младшими
            await Task.Delay(_retryDelay, cancellationToken);
            while (retry.Count > 0)
            {
                batch.Add(new PendingMessage(retry.Dequeue()));
            }
        }
        else
        {
            // первое сообщение ждём блокирующе; если есть несохранённый прогресс
            // и истекла каденция — ожидание ограничено остатком каденса:
            // по таймауту цикл выходит на checkpoint-only транзакцию
            var idleBudget = IdleCheckpointBudget();
            if (idleBudget is { } dueNow && dueNow <= TimeSpan.Zero)
            {
                await SaveIdleCheckpointAsync(checkpointBackoff, cancellationToken);
                return true;
            }

            var readable = await WaitToReadAsync(input, idleBudget, cancellationToken);
            if (readable is null)
            {
                await SaveIdleCheckpointAsync(checkpointBackoff, cancellationToken);
                return true;
            }

            if (!readable.Value)
            {
                return false;
            }

            batch.Add(new PendingMessage(await input.ReadAsync(cancellationToken)));
        }

        // добор батча без ожидания: librdkafka склеивает записи в сетевые батчи,
        // пока не истёк linger, — отдаём ему пачку подряд; TryRead не ждёт:
        // канал пуст — отправляем накопленное сразу, не удерживая сообщения
        while (batch.Count < _batchSize && input.TryRead(out var message))
        {
            batch.Add(new PendingMessage(message));
        }

        await PublishBatchTransactionAsync(batch, retry, cancellationToken);
        metrics.TouchIteration();
        return true;
    }

    private static async Task<bool?> WaitToReadAsync(
        ChannelReader<OutboxMessage> input,
        TimeSpan? budget,
        CancellationToken cancellationToken)
    {
        if (budget is not { } remaining)
        {
            return await input.WaitToReadAsync(cancellationToken);
        }

        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        bounded.CancelAfter(remaining);
        try
        {
            return await input.WaitToReadAsync(bounded.Token);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            // истёк бюджет каденса простоя — выйти на checkpoint-only транзакцию
            return null;
        }
    }

    /// <summary>
    /// Опубликовать батч событий одной транзакцией.
    /// </summary>
    private async Task PublishBatchTransactionAsync(
        List<PendingMessage> batch,
        Queue<OutboxMessage> retry,
        CancellationToken cancellationToken)
    {
        PrepareHeaders(batch);

        if (batch.All(pending => pending.Message.CarriesPositionOnly) && !CheckpointDue())
        {
            // публиковать и фиксировать нечего: позицию запишет checkpoint-транзакция простоя по каденсу
            DeliverPositionCarriers(batch);
            return;
        }

        var failed = new List<OutboxMessage>();
        try
        {
            OpenTransaction("Открытие транзакции публикации отклонено: сработал fencing продюсера — лидерство потеряно.");
        }
        catch
        {
            // транзакция не открыта: батч возвращается в очередь повторов
            EnqueueAll(batch, retry);
            throw;
        }

        ulong? deliveredLsn = null;
        var allDelivered = true;
        var checkpointPlanned = false;
        var deliveredHeartbeats = 0;
        try
        {
            foreach (var pending in batch)
            {
                if (!pending.Message.CarriesPositionOnly)
                {
                    ProduceMessage(pending, cancellationToken);
                }
            }

            foreach (var pending in batch)
            {
                if (pending.Message.CarriesPositionOnly)
                {
                    // без публикации: позиция — если всё старшее в батче доставлено
                    if (allDelivered && pending.Message.TransactionEndLsn is { } positionLsn
                        && (deliveredLsn is null || positionLsn > deliveredLsn))
                    {
                        deliveredLsn = positionLsn;
                        if (pending.Message.IsHeartbeat)
                        {
                            deliveredHeartbeats++;
                        }
                    }

                    continue;
                }

                if (pending.Delivery is null)
                {
                    allDelivered = false;
                    failed.Add(pending.Message);
                    continue;
                }

                try
                {
                    await pending.Delivery;
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    metrics.AdjustPendingEvents(-1);
                    allDelivered = false;
                    failed.Add(pending.Message);
                    continue;
                }
                catch (Exception exception)
                {
                    metrics.AdjustPendingEvents(-1);
                    metrics.RegisterError();
                    logger.LogError(
                        exception,
                        "Подтверждение доставки сообщения {MessageId} в топик {Topic} не получено: повтор через {RetryDelaySeconds} с.",
                        pending.Message.Id,
                        pending.Message.Topic,
                        _retryDelay.TotalSeconds);
                    allDelivered = false;
                    failed.Add(pending.Message);
                    continue;
                }

                metrics.AdjustPendingEvents(-1);
                metrics.RegisterSentMessage();
                metrics.ObservePublishLatency(Stopwatch.GetElapsedTime(pending.StartedTicks).TotalSeconds);
                metrics.ObserveMessageAge(AgeSeconds(pending.Message.CreatedAt, timeProvider.GetUtcNow().UtcDateTime));
                if (allDelivered
                    && pending.Message.TransactionEndLsn is { } transactionEndLsn
                    && (deliveredLsn is null || transactionEndLsn > deliveredLsn))
                {
                    deliveredLsn = transactionEndLsn;
                }
            }

            // checkpoint едет той же транзакцией, что и события: фиксируются
            // атомарно, позиция — водяной знак полностью доставленного батча
            if (allDelivered && deliveredLsn is { } watermark
                && CheckpointDue() && watermark > progress.CheckpointedPosition)
            {
                await checkpointStore.ProduceInTransactionAsync(CreateCheckpointState(watermark), cancellationToken);
                checkpointPlanned = true;
            }

            producer.CommitTransaction(OutboxProducerConfig.TransactionOperationTimeout);
        }
        catch (Exception exception)
        {
            // commit не прошёл — фиксации нет, весь батч повторяется;
            // fencing — в ошибке транзакции или в откате — потеря лидерства
            EnqueueAll(batch, retry);
            if (TryAbortAndFindFencing(exception) is { } fenced)
            {
                throw new LeadershipLostException(
                    "Транзакция публикации отклонена: сработал fencing продюсера — лидерство потеряно.",
                    fenced);
            }

            throw;
        }

        var now = timeProvider.GetUtcNow().UtcDateTime;
        if (deliveredLsn is { } committed)
        {
            progress.MarkDelivered(committed);
        }

        for (var i = 0; i < deliveredHeartbeats; i++)
        {
            metrics.RegisterHeartbeat();
        }

        if (checkpointPlanned && deliveredLsn is { } checkpointed)
        {
            progress.MarkCheckpointed(checkpointed, now);
            metrics.RegisterCheckpointSaved();
            _lastCheckpointAt = timeProvider.GetUtcNow();
            logger.LogDebug(
                "Транзакция с checkpoint {Lsn} зафиксирована.",
                LsnText.Format(checkpointed));
        }

        if (!allDelivered)
        {
            foreach (var message in failed)
            {
                retry.Enqueue(message);
            }
        }
    }

    /// <summary>
    /// Остаток ожидания до checkpoint-транзакции простоя (null — ждать нечего).
    /// </summary>
    private TimeSpan? IdleCheckpointBudget() =>
        progress.DeliveredPosition <= progress.CheckpointedPosition
            ? null
            : _lastCheckpointAt is { } last
                ? timeProvider.GetUtcNow() - last >= _checkpointInterval
                    ? TimeSpan.Zero
                    : _checkpointInterval - (timeProvider.GetUtcNow() - last)
                : TimeSpan.Zero;

    private bool CheckpointDue() =>
        _lastCheckpointAt is not { } last || timeProvider.GetUtcNow() - last >= _checkpointInterval;

    /// <summary>
    /// Отметить доставленными сообщения батча, несущие только позицию (heartbeat и маркеры).
    /// </summary>
    private void DeliverPositionCarriers(List<PendingMessage> batch)
    {
        ulong? delivered = null;
        foreach (var pending in batch)
        {
            if (pending.Message.TransactionEndLsn is { } positionLsn)
            {
                delivered = Math.Max(delivered ?? 0UL, positionLsn);
                if (pending.Message.IsHeartbeat)
                {
                    metrics.RegisterHeartbeat();
                }
            }
        }

        if (delivered is { } position)
        {
            progress.MarkDelivered(position);
        }
    }

    /// <summary>
    /// Состояние checkpoint для позиции по идентичности кластера текущего срока лидерства.
    /// </summary>
    private CheckpointState CreateCheckpointState(ulong lsn)
    {
        if (progress.Identity is not { } identity)
        {
            throw new InvalidOperationException(
                "Идентификатор кластера PostgreSQL срока лидерства не установлен — checkpoint без system_identifier и timeline невозможен.");
        }

        return new CheckpointState(lsn, identity.SystemIdentifier, identity.Timeline);
    }

    /// <summary>
    /// Сохранить несохранённый прогресс при простое потока.
    /// </summary>
    private async Task SaveIdleCheckpointAsync(RetryBackoff checkpointBackoff, CancellationToken cancellationToken)
    {
        var target = progress.DeliveredPosition;
        var state = CreateCheckpointState(target);
        try
        {
            await checkpointStore.SaveTransactionAsync(state, cancellationToken);
        }
        catch (ProducerRecoveryRequiredException)
        {
            // продюсер непригоден: повтор по каденсу бессмыслен
            metrics.RegisterCheckpointError();
            throw;
        }
        catch (Exception exception) when (Fencing.IsFenced(exception))
        {
            throw new LeadershipLostException(
                "Сохранение checkpoint отклонено: сработал fencing продюсера — лидерство потеряно.",
                exception);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            metrics.RegisterCheckpointError();
            var delay = checkpointBackoff.NextDelay();
            logger.LogError(
                exception,
                "Сохранение checkpoint {Lsn} не выполнено: повтор через {DelaySeconds} с.",
                LsnText.Format(target),
                delay.TotalSeconds);
            try
            {
                await Task.Delay(delay, cancellationToken);
            }
            catch (OperationCanceledException)
            {
                // финальное сохранение канала завершения доделает прогресс
            }

            return;
        }

        progress.MarkCheckpointed(target, timeProvider.GetUtcNow().UtcDateTime);
        metrics.RegisterCheckpointSaved();
        checkpointBackoff.Reset();
        _lastCheckpointAt = timeProvider.GetUtcNow();
    }

    /// <summary>
    /// Финально сохранить несохранённый прогресс при завершении канала.
    /// </summary>
    private async Task SaveFinalCheckpointAsync()
    {
        if (progress.DeliveredPosition <= progress.CheckpointedPosition)
        {
            return;
        }

        var target = progress.DeliveredPosition;
        try
        {
            await checkpointStore.SaveTransactionAsync(CreateCheckpointState(target), CancellationToken.None);
            progress.MarkCheckpointed(target, timeProvider.GetUtcNow().UtcDateTime);
            metrics.RegisterCheckpointSaved();
        }
        catch (Exception exception)
        {
            metrics.RegisterCheckpointError();
            logger.LogError(exception, "Финальное сохранение checkpoint {Lsn} не выполнено.", LsnText.Format(target));
        }
    }

    private void EnqueueAll(List<PendingMessage> batch, Queue<OutboxMessage> retry)
    {
        foreach (var pending in batch)
        {
            retry.Enqueue(pending.Message);
        }
    }

    /// <summary>
    /// Открыть транзакцию публикации: fencing — потеря лидерства, прочий отказ — непригодность продюсера.
    /// </summary>
    /// <param name="fencedMessage">Сообщение потери лидерства.</param>
    /// <exception cref="LeadershipLostException">Сработал fencing продюсера.</exception>
    /// <exception cref="ProducerRecoveryRequiredException">Отказ без fencing.</exception>
    private void OpenTransaction(string fencedMessage)
    {
        try
        {
            producer.BeginTransaction();
        }
        catch (Exception exception)
        {
            if (Fencing.IsFenced(exception))
            {
                throw new LeadershipLostException(fencedMessage, exception);
            }

            // отказ без fencing: продюсер непригоден
            throw new ProducerRecoveryRequiredException("Открытие транзакции публикации отклонено без fencing.", exception);
        }
    }

    /// <summary>
    /// Откатить незакрытую транзакцию публикации; результат — ошибка fencing транзакции или отката (null — fencing нет).
    /// </summary>
    /// <param name="transactionError">Сбой транзакции.</param>
    /// <returns>Ошибка fencing транзакции или отката; null — fencing нет.</returns>
    /// <exception cref="ProducerRecoveryRequiredException">Откат не завершился без fencing при сбое транзакции без fencing.</exception>
    private Exception? TryAbortAndFindFencing(Exception transactionError)
    {
        try
        {
            producer.AbortTransaction(OutboxProducerConfig.TransactionOperationTimeout);
        }
        catch (Exception exception) when (Fencing.IsFenced(exception))
        {
            return exception;
        }
        catch (Exception exception) when (!Fencing.IsFenced(transactionError))
        {
            // откат не завершился: продюсер непригоден
            logger.LogError(exception, "Откат незакрытой транзакции публикации не завершён.");
            throw new ProducerRecoveryRequiredException(
                "Откат незакрытой транзакции публикации не завершён.",
                exception,
                transactionError);
        }
        catch (Exception exception)
        {
            // транзакция упала по fencing: неудачный откат причины не меняет
            logger.LogDebug(exception, "Откат незакрытой транзакции публикации не выполнен.");
        }

        return Fencing.IsFenced(transactionError) ? transactionError : null;
    }

    private void ProduceMessage(PendingMessage pending, CancellationToken cancellationToken)
    {
        try
        {
            var message = new Message<byte[], byte[]>
            {
                Key = pending.Message.Key,
                Value = pending.Message.Body,
                Headers = pending.Headers,
                Timestamp = new Timestamp(pending.Message.CreatedAt, TimestampType.CreateTime),
            };
            pending.StartedTicks = Stopwatch.GetTimestamp();
            metrics.AdjustPendingEvents(1);
            pending.Delivery = pending.Message.Partition is { } partition
                ? producer.ProduceAsync(
                    new TopicPartition(pending.Message.Topic, new Partition(partition)),
                    message,
                    cancellationToken)
                : producer.ProduceAsync(pending.Message.Topic, message, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            metrics.AdjustPendingEvents(-1);
            throw;
        }
        catch (Exception exception)
        {
            metrics.AdjustPendingEvents(-1);
            metrics.RegisterError();
            logger.LogError(
                exception,
                "Отправка сообщения {MessageId} в топик {Topic} не принята: повтор через {RetryDelaySeconds} с.",
                pending.Message.Id,
                pending.Message.Topic,
                _retryDelay.TotalSeconds);
        }
    }

    /// <summary>
    /// Разобрать заголовки сообщений батча; сообщения с ошибкой формата пропускаются.
    /// </summary>
    private void PrepareHeaders(List<PendingMessage> batch)
    {
        for (var i = batch.Count - 1; i >= 0; i--)
        {
            var pending = batch[i];
            if (pending.Message.CarriesPositionOnly || pending.Headers is not null)
            {
                continue;
            }

            if (TryParseHeaders(pending.Message, WalSource, out var headers))
            {
                pending.Headers = headers;
                continue;
            }

            // сообщение несло LSN своей транзакции: позицию двигает маркер
            if (pending.Message.TransactionEndLsn is not null)
            {
                pending.Message.IsPositionMarker = true;
            }
            else
            {
                batch.RemoveAt(i);
            }
        }
    }

    private bool TryParseHeaders(OutboxMessage message, string source, out Headers? headers)
    {
        try
        {
            headers = ParseHeaders(message.Headers);
            return true;
        }
        catch (FormatException exception)
        {
            var position = message.TransactionEndLsn is { } lsn ? $", LSN {LsnText.Format(lsn)}" : string.Empty;
            malformed.Skip(
                MalformedMessageKind.Headers,
                exception,
                $"заголовки сообщения {message.Id} {source} (topic {message.Topic}{position}): '{message.Headers}'");
            headers = null;
            return false;
        }
    }

    private static Headers ParseHeaders(string value)
    {
        Dictionary<string, string?>? parsed;
        try
        {
            parsed = JsonSerializer.Deserialize<Dictionary<string, string?>>(value);
        }
        catch (JsonException exception)
        {
            throw new FormatException("Поле headers: ожидается JSON-объект строковых значений.", exception);
        }

        if (parsed is null)
        {
            throw new FormatException("Поле headers: ожидается JSON-объект строковых значений.");
        }

        var headers = new Headers();
        foreach (var (name, headerValue) in parsed)
        {
            if (headerValue is null)
            {
                throw new FormatException($"Поле headers: значение заголовка '{name}' не может быть null.");
            }

            headers.Add(name, Encoding.UTF8.GetBytes(headerValue));
        }

        return headers;
    }

    private void ReleasePendingCounters(List<PendingMessage> batch, bool[] pendingDecremented)
    {
        for (var i = 0; i < batch.Count; i++)
        {
            if (batch[i].Delivery is not null && !pendingDecremented[i])
            {
                metrics.AdjustPendingEvents(-1);
                pendingDecremented[i] = true;
            }
        }
    }

    private static double AgeSeconds(DateTime createdAt, DateTime now)
    {
        var age = now - createdAt;
        return age.TotalSeconds < 0 ? 0 : age.TotalSeconds;
    }

    private sealed class PendingMessage(OutboxMessage message)
    {
        public OutboxMessage Message { get; } = message;

        public Headers? Headers { get; set; }

        public Task<DeliveryResult<byte[], byte[]>>? Delivery { get; set; }

        public long StartedTicks { get; set; }
    }
}
