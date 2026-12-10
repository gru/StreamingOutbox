using CdcOutbox.Core.Processing;
using Prometheus;

namespace CdcOutbox.Core.Metrics;

/// <summary>
/// Метрики outbox-процессора, экспортируемые через /metrics.
/// </summary>
public sealed class OutboxMetrics
{
    private readonly string _slotName;
    private readonly Gauge _isActive;
    private readonly Gauge _lastIterationTimestamp;
    private readonly Gauge _readMessages;
    private readonly Counter _errors;
    private readonly Counter _skippedMessages;
    private readonly Counter _sentMessages;
    private readonly Counter _heartbeats;
    private readonly Histogram _publishLatency;
    private readonly Histogram _messageAge;
    private readonly Gauge _pendingEvents;
    private readonly Gauge _checkpointAge;
    private readonly Gauge _checkpointLag;
    private readonly Counter _checkpointErrors;
    private readonly Counter _checkpointSkips;
    private readonly Counter _slotReconnects;
    private readonly Counter _failovers;
    private readonly Gauge _futurePartitions;
    private readonly Counter _partitionsCreated;
    private readonly Counter _partitionsDropped;
    private readonly Counter _partitionAutoRecoveries;
    private readonly Counter _partitionRecoveredMessages;

    /// <summary>
    /// Метрики на переданном реестре (в сервисе — DefaultRegistry, экспортируемый /metrics).
    /// </summary>
    /// <param name="registry">Реестр Prometheus.</param>
    /// <param name="slotName">Имя replication slot — значение label slot (из <c>ReplicationOptions.SlotName</c>, без дефолта: имя слота — конфигурация, а не константа).</param>
    public OutboxMetrics(CollectorRegistry registry, string slotName)
    {
        _slotName = slotName;
        var factory = Prometheus.Metrics.WithCustomRegistry(registry);

        _isActive = factory.CreateGauge(
            "outbox_processor_is_active",
            "Активность экземпляра outbox-процессора: 1 — работает, 0 — нет.",
            new GaugeConfiguration { LabelNames = new[] { "slot" } });

        _lastIterationTimestamp = factory.CreateGauge(
            "outbox_processor_last_iteration_timestamp_seconds",
            "Unix timestamp (с) запуска последней итерации цикла обработки.",
            new GaugeConfiguration { LabelNames = new[] { "slot" } });

        _readMessages = factory.CreateGauge(
            "outbox_processor_read_messages_current",
            "Количество outbox-сообщений, декодированных из потока слота с момента запуска экземпляра (обнуляется при рестарте).",
            new GaugeConfiguration { LabelNames = new[] { "slot" } });

        _errors = factory.CreateCounter(
            "outbox_processor_errors_total",
            "Общее количество ошибок работы экземпляра outbox-процессора.",
            new CounterConfiguration { LabelNames = new[] { "slot" } });

        _skippedMessages = factory.CreateCounter(
            "outbox_skipped_messages_total",
            "Количество пропущенных некорректных данных (ошибки формата): кадр OBX или сообщение с некорректными заголовками.",
            new CounterConfiguration { LabelNames = new[] { "slot", "reason" } });

        _sentMessages = factory.CreateCounter(
            "outbox_processor_sent_messages_total",
            "Количество outbox-сообщений, опубликованных в Kafka с подтверждением брокера, с момента запуска экземпляра.",
            new CounterConfiguration { LabelNames = new[] { "slot" } });

        _heartbeats = factory.CreateCounter(
            "outbox_heartbeats_total",
            "Количество heartbeat-сообщений, прошедших конвейер и продвинувших позицию доставки.",
            new CounterConfiguration { LabelNames = new[] { "slot" } });

        _publishLatency = factory.CreateHistogram(
            "outbox_processor_publish_latency_seconds",
            "Время от отправки события в Kafka до получения подтверждения, с.",
            new HistogramConfiguration
            {
                LabelNames = new[] { "slot" },
                Buckets = new[] { 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5 },
            });

        _messageAge = factory.CreateHistogram(
            "outbox_message_age_seconds",
            "Сквозная задержка от сохранения сообщения в outbox до подтверждения публикации, с (наблюдается в момент подтверждения).",
            new HistogramConfiguration
            {
                LabelNames = new[] { "slot" },
                Buckets = new[] { 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300 },
            });

        _pendingEvents = factory.CreateGauge(
            "outbox_processor_pending_events_current",
            "Количество событий, отправленных в Kafka и ожидающих подтверждения.",
            new GaugeConfiguration { LabelNames = new[] { "slot" } });

        _checkpointAge = factory.CreateGauge(
            "outbox_checkpoint_age_seconds",
            "Время с последнего подтверждённо сохранённого checkpoint, с.",
            new GaugeConfiguration { LabelNames = new[] { "slot" } });

        _checkpointLag = factory.CreateGauge(
            "outbox_checkpoint_lag_bytes",
            "Разница между прочитанной позицией WAL и позицией подтверждённо сохранённого checkpoint, байт.",
            new GaugeConfiguration { LabelNames = new[] { "slot" } });

        _checkpointErrors = factory.CreateCounter(
            "outbox_checkpoint_errors_total",
            "Общее количество ошибок сохранения checkpoint.",
            new CounterConfiguration { LabelNames = new[] { "slot" } });

        _checkpointSkips = factory.CreateCounter(
            "outbox_checkpoint_skips_total",
            "Принятия позиции слота как checkpoint при старте: confirmed_flush слота опережал сохранённый checkpoint, окно между позициями пропускается.",
            new CounterConfiguration { LabelNames = new[] { "slot" } });

        _slotReconnects = factory.CreateCounter(
            "outbox_slot_reconnects_total",
            "Количество переподключений к replication slot (разрывы walsender: failover/switchover PostgreSQL, сетевые сбои, backpressure-таймауты).",
            new CounterConfiguration { LabelNames = new[] { "slot" } });

        _failovers = factory.CreateCounter(
            "outbox_failovers_total",
            "Количество получений лидерства в consumer group cdc-checkpoints (арбитраж Active-Passive): первое избрание = 1, каждая смена лидера в пользу экземпляра +1; перезапуск процесса обнуляет (счётчик в памяти).",
            new CounterConfiguration { LabelNames = new[] { "slot" } });

        _futurePartitions = factory.CreateGauge(
            "outbox_future_partitions_count",
            "Текущее количество предсозданных будущих часовых страховочных партиций.",
            new GaugeConfiguration { LabelNames = new[] { "slot" } });

        _partitionsCreated = factory.CreateCounter(
            "outbox_partitions_created_total",
            "Общее количество созданных часовых страховочных партиций.",
            new CounterConfiguration { LabelNames = new[] { "slot" } });

        _partitionsDropped = factory.CreateCounter(
            "outbox_partitions_dropped_total",
            "Общее количество удалённых доставленных часовых страховочных партиций.",
            new CounterConfiguration { LabelNames = new[] { "slot" } });

        _partitionAutoRecoveries = factory.CreateCounter(
            "outbox_partition_auto_recoveries_total",
            "Количество выполненных циклов автоматического 24/7 восстановления доставки из страховочных партиций.",
            new CounterConfiguration { LabelNames = new[] { "slot" } });

        _partitionRecoveredMessages = factory.CreateCounter(
            "outbox_partition_recovered_messages_total",
            "Общее количество сообщений, дочитанных и опубликованных из страховочных партиций при авто-восстановлении.",
            new CounterConfiguration { LabelNames = new[] { "slot" } });
    }

    /// <summary>
    /// Отметить активность процессора (1) или остановку (0).
    /// </summary>
    /// <param name="active">Признак активности.</param>
    public void SetActive(bool active)
    {
        _isActive.WithLabels(_slotName).Set(active ? 1 : 0);
    }

    /// <summary>
    /// Зафиксировать запуск очередной итерации цикла обработки.
    /// </summary>
    public void TouchIteration()
    {
        _lastIterationTimestamp.WithLabels(_slotName).SetToCurrentTimeUtc();
    }

    /// <summary>
    /// Учесть прочитанное из слота outbox-сообщение.
    /// </summary>
    public void RegisterReadMessage()
    {
        _readMessages.WithLabels(_slotName).Inc();
    }

    /// <summary>
    /// Зарегистрировать ошибку работы процессора.
    /// </summary>
    public void RegisterError()
    {
        _errors.WithLabels(_slotName).Inc();
    }

    /// <summary>
    /// Зарегистрировать пропуск некорректных данных.
    /// </summary>
    /// <param name="kind">Вид некорректных данных.</param>
    public void RegisterSkippedMessage(MalformedMessageKind kind)
    {
        _skippedMessages.WithLabels(_slotName, ReasonLabel(kind)).Inc();
    }

    /// <summary>
    /// Учесть outbox-сообщение, подтверждённое брокером.
    /// </summary>
    public void RegisterSentMessage()
    {
        _sentMessages.WithLabels(_slotName).Inc();
    }

    /// <summary>
    /// Учесть heartbeat-сообщение, продвинувшее позицию доставки.
    /// </summary>
    public void RegisterHeartbeat()
    {
        _heartbeats.WithLabels(_slotName).Inc();
    }

    /// <summary>
    /// Зафиксировать задержку подтверждения публикации.
    /// </summary>
    /// <param name="seconds">Время от отправки в Kafka до подтверждения, с.</param>
    public void ObservePublishLatency(double seconds)
    {
        _publishLatency.WithLabels(_slotName).Observe(seconds);
    }

    /// <summary>
    /// Зафиксировать сквозную задержку доставки сообщения.
    /// </summary>
    /// <param name="seconds">Время от сохранения в outbox до подтверждения, с.</param>
    public void ObserveMessageAge(double seconds)
    {
        _messageAge.WithLabels(_slotName).Observe(seconds);
    }

    /// <summary>
    /// Изменить количество событий, ожидающих подтверждения Kafka.
    /// </summary>
    /// <param name="delta">Приращение: 1 при отправке, -1 при получении решения по репорту.</param>
    public void AdjustPendingEvents(int delta)
    {
        _pendingEvents.WithLabels(_slotName).Inc(delta);
    }

    /// <summary>
    /// Зафиксировать подтверждённо сохранённый checkpoint (возраст сбрасывается в ноль).
    /// </summary>
    public void RegisterCheckpointSaved()
    {
        _checkpointAge.WithLabels(_slotName).Set(0);
    }

    /// <summary>
    /// Установить текущий возраст последнего сохранённого checkpoint.
    /// </summary>
    /// <param name="age">Время с последнего сохранённого checkpoint.</param>
    public void SetCheckpointAge(TimeSpan age)
    {
        _checkpointAge.WithLabels(_slotName).Set(age.TotalSeconds < 0 ? 0 : age.TotalSeconds);
    }

    /// <summary>
    /// Установить отставание checkpoint от прочитанной позиции WAL, байт.
    /// </summary>
    /// <param name="bytes">Разница позиций.</param>
    public void SetCheckpointLagBytes(long bytes)
    {
        _checkpointLag.WithLabels(_slotName).Set(bytes > 0 ? bytes : 0);
    }

    /// <summary>
    /// Зарегистрировать ошибку сохранения checkpoint.
    /// </summary>
    public void RegisterCheckpointError()
    {
        _checkpointErrors.WithLabels(_slotName).Inc();
    }

    /// <summary>
    /// Зарегистрировать принятие позиции слота как checkpoint при пропуске окна на старте.
    /// </summary>
    public void RegisterCheckpointSkip()
    {
        _checkpointSkips.WithLabels(_slotName).Inc();
    }

    /// <summary>
    /// Зарегистрировать переподключение к replication slot (каждая сессия чтения, кроме первой).
    /// </summary>
    public void RegisterSlotReconnect()
    {
        _slotReconnects.WithLabels(_slotName).Inc();
    }

    /// <summary>
    /// Зарегистрировать получение лидерства (арбитраж Active-Passive).
    /// </summary>
    public void RegisterFailover()
    {
        _failovers.WithLabels(_slotName).Inc();
    }

    /// <summary>
    /// Установить текущее количество предсозданных будущих часовых партиций.
    /// </summary>
    /// <param name="count">Число будущих партиций.</param>
    public void SetFuturePartitionsCount(int count)
    {
        _futurePartitions.WithLabels(_slotName).Set(count > 0 ? count : 0);
    }

    /// <summary>
    /// Учесть созданные часовые страховочные партиции.
    /// </summary>
    /// <param name="count">Количество созданных партиций.</param>
    public void RegisterPartitionsCreated(int count)
    {
        if (count > 0)
        {
            _partitionsCreated.WithLabels(_slotName).Inc(count);
        }
    }

    /// <summary>
    /// Учесть удалённые доставленные часовые страховочные партиции.
    /// </summary>
    /// <param name="count">Количество удалённых партиций.</param>
    public void RegisterPartitionsDropped(int count)
    {
        if (count > 0)
        {
            _partitionsDropped.WithLabels(_slotName).Inc(count);
        }
    }

    /// <summary>
    /// Зарегистрировать выполненный цикл авто-восстановления из страховочных партиций.
    /// </summary>
    public void RegisterPartitionAutoRecovery()
    {
        _partitionAutoRecoveries.WithLabels(_slotName).Inc();
    }

    /// <summary>
    /// Учесть сообщения, восстановленные из страховочных партиций.
    /// </summary>
    /// <param name="count">Количество опубликованных сообщений.</param>
    public void RegisterPartitionRecoveredMessages(long count)
    {
        if (count > 0)
        {
            _partitionRecoveredMessages.WithLabels(_slotName).Inc(count);
        }
    }

    private static string ReasonLabel(MalformedMessageKind kind) => kind switch
    {
        MalformedMessageKind.Frame => "frame",
        MalformedMessageKind.Headers => "headers",
        _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, "Неизвестный вид некорректных данных."),
    };
}
