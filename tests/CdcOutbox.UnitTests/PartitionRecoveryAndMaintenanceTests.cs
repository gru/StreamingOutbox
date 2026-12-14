using System.Text;
using CdcOutbox.Core;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Partitions;
using CdcOutbox.Core.Processing;
using CdcOutbox.Core.Redundancy;
using CdcOutbox.Core.Replication;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Prometheus;
using Shouldly;
using Xunit;

namespace CdcOutbox.UnitTests;

public sealed class PartitionRecoveryAndMaintenanceTests
{
    [Fact]
    public void FindRecoveryReason_InvalidatedSlot_TriggersRecoveryWithOrWithoutCheckpoint()
    {
        var invalidatedSlot = new SlotCatalogEntry("pgoutput", true, WalStatus: "lost", InvalidationReason: "wal_removed");

        var withoutCheckpoint = OutboxStartupChecks.FindRecoveryReason(null, invalidatedSlot, 1001L, 1, null);
        var withCheckpoint = OutboxStartupChecks.FindRecoveryReason(
            new CheckpointState(0x100UL, 1001L, 1),
            invalidatedSlot,
            1001L,
            1,
            0L);

        withoutCheckpoint.ShouldNotBeNull();
        withoutCheckpoint.ShouldContain("инвалидирован");
        withCheckpoint.ShouldNotBeNull();
        withCheckpoint.ShouldContain("wal_removed");
    }

    [Fact]
    public void FindRecoveryReason_SystemIdentifierOrTimelineMismatch_TriggersRecovery()
    {
        var slot = new SlotCatalogEntry("pgoutput", true, WalStatus: "reserved");
        var state = new CheckpointState(0x200UL, SystemIdentifier: 1111L, Timeline: 1);

        var sysReason = OutboxStartupChecks.FindRecoveryReason(state, slot, currentSystemIdentifier: 2222L, currentTimeline: 1, confirmedFlushDiffBytes: 0L);
        var timelineReason = OutboxStartupChecks.FindRecoveryReason(state, slot, currentSystemIdentifier: 1111L, currentTimeline: 2, confirmedFlushDiffBytes: -64L);

        sysReason.ShouldNotBeNull();
        sysReason.ShouldContain("system_identifier");
        timelineReason.ShouldNotBeNull();
        timelineReason.ShouldContain("timeline");
    }

    [Fact]
    public void FindRecoveryReason_MissingSlotOrBehindSlotOrNullFlush_WithCheckpoint_TriggersRecovery()
    {
        var state = new CheckpointState(0x200UL, 1001L, 1);
        var healthySlot = new SlotCatalogEntry("pgoutput", true, WalStatus: "reserved");

        OutboxStartupChecks.FindRecoveryReason(state, slot: null, 1001L, 1, null).ShouldNotBeNull();
        OutboxStartupChecks.FindRecoveryReason(state, healthySlot, 1001L, 1, confirmedFlushDiffBytes: null).ShouldNotBeNull();
        OutboxStartupChecks.FindRecoveryReason(state, healthySlot, 1001L, 1, confirmedFlushDiffBytes: 64L).ShouldNotBeNull();
    }

    [Fact]
    public void FindRecoveryReason_ColdStartWithoutCheckpoint_TriggersInitialSyncAndSlotCreation()
    {
        var healthySlot = new SlotCatalogEntry("pgoutput", true, WalStatus: "reserved");

        var absentSlotReason = OutboxStartupChecks.FindRecoveryReason(null, null, 1001L, 1, null);
        var existingSlotReason = OutboxStartupChecks.FindRecoveryReason(null, healthySlot, 1001L, 1, null);

        absentSlotReason.ShouldNotBeNull();
        absentSlotReason.ShouldContain("Отсутствуют слот и сохранённый checkpoint");
        existingSlotReason.ShouldNotBeNull();
        existingSlotReason.ShouldContain("Отсутствует сохранённый checkpoint");
    }

    [Fact]
    public async Task MaintenanceWorker_PeriodicTimer_RunsImmediatelyAndOnEveryInterval()
    {
        var time = new ManualTimeProvider(new DateTimeOffset(2026, 12, 8, 10, 0, 0, TimeSpan.Zero));
        var registryClient = new RecordingPartitionRegistryClient
        {
            EnsureResult = new PartitionEnsureResult(CreatedCount: 2, FuturePartitionsCount: 48),
            SealResult = 1,
            DropSequence = new Queue<int>([1, 0, 1, 0]),
        };
        var catalog = new FakeSlotCatalog(inRecovery: false);
        var progress = new ReplicationProgress();
        progress.SetIdentity(new ClusterIdentity(777L, 2));
        progress.SetInitialCheckpointedPosition(0x500UL);

        var prometheus = new CollectorRegistry();
        var metrics = new OutboxMetrics(prometheus, slotName: "it_slot");
        var worker = new OutboxPartitionMaintenanceWorker(
            registryClient,
            catalog,
            progress,
            Options.Create(new PartitionOptions
            {
                Enabled = true,
                PrecreateHours = 48,
                MaintenanceIntervalMinutes = 15,
                SealGraceMinutes = 5,
                RetentionHours = 0,
            }),
            time,
            metrics,
            NullLogger<OutboxPartitionMaintenanceWorker>.Instance);

        using var cts = new CancellationTokenSource();
        var running = worker.RunAsync(cts.Token);

        // В цикле Drop вызывается ДО Seal, поэтому ждём завершения SealCalls + регистрации таймера.
        var firstDone = await TestWait.WaitForAsync(
            () => registryClient.SealCalls >= 1 && time.HasActiveTimers,
            TimeSpan.FromSeconds(5));
        firstDone.ShouldBeTrue();
        registryClient.EnsureCalls.ShouldBe(1);
        registryClient.DropCalls.ShouldBe(2);
        registryClient.SealCalls.ShouldBe(1);
        registryClient.LastDropCheckpointLsn.ShouldBe(0x500UL);
        registryClient.LastDropExpectedSystemIdentifier.ShouldBe(777L);
        registryClient.LastDropExpectedTimeline.ShouldBe(2);
        // SetInitialCheckpointedPosition не должен трогать живой CheckpointedPosition (сигналы для OutboxSlotReader)
        progress.CheckpointedPosition.ShouldBe(0UL);
        progress.ConfirmedCheckpointForMaintenance.ShouldBe(0x500UL);

        // Как только появился живой checkpoint (даже ниже стартового после нестрогого failover), используется только он
        progress.MarkCheckpointed(0x300UL, time.GetUtcNow().UtcDateTime);
        progress.ConfirmedCheckpointForMaintenance.ShouldBe(0x300UL);

        time.Advance(TimeSpan.FromMinutes(15));
        var secondDone = await TestWait.WaitForAsync(() => registryClient.SealCalls >= 2, TimeSpan.FromSeconds(5));
        secondDone.ShouldBeTrue();
        registryClient.EnsureCalls.ShouldBe(2);
        registryClient.DropCalls.ShouldBe(4);
        registryClient.SealCalls.ShouldBe(2);
        registryClient.LastDropCheckpointLsn.ShouldBe(0x300UL);

        await cts.CancelAsync();
        await running;

        var exported = await MetricsExport.ExportAsync(prometheus);
        exported.ShouldContain("outbox_future_partitions_count{slot=\"it_slot\"} 48");
        exported.ShouldContain("outbox_partitions_created_total{slot=\"it_slot\"} 4");
        exported.ShouldContain("outbox_partitions_dropped_total{slot=\"it_slot\"} 2");
    }

    [Fact]
    public async Task MaintenanceWorker_SkipsDropWithoutCheckpointOrIdentity()
    {
        var registryClient = new RecordingPartitionRegistryClient
        {
            EnsureResult = new PartitionEnsureResult(0, 48),
            SealResult = 1,
            DropSequence = new Queue<int>([1, 1, 1, 0]),
        };
        var catalog = new FakeSlotCatalog(inRecovery: false);
        var progress = new ReplicationProgress();
        var metrics = new OutboxMetrics(new CollectorRegistry(), slotName: "it_slot");

        var worker = new OutboxPartitionMaintenanceWorker(
            registryClient,
            catalog,
            progress,
            Options.Create(new PartitionOptions { Enabled = true }),
            TimeProvider.System,
            metrics,
            NullLogger<OutboxPartitionMaintenanceWorker>.Instance);

        // 1. Без checkpoint и без идентичности кластера — ensure и seal выполняются, drop пропускается
        await worker.RunCycleAsync(CancellationToken.None);
        registryClient.EnsureCalls.ShouldBe(1);
        registryClient.SealCalls.ShouldBe(1);
        registryClient.DropCalls.ShouldBe(0);

        // 2. Checkpoint есть, идентичности кластера нет — drop пропускается
        progress.MarkCheckpointed(0x900UL, DateTime.UtcNow);
        await worker.RunCycleAsync(CancellationToken.None);
        registryClient.DropCalls.ShouldBe(0);

        // 3. Checkpoint и идентичность заданы — drop выгребает все готовые партиции отдельными короткими вызовами до 0
        progress.SetIdentity(new ClusterIdentity(999L, 3));
        await worker.RunCycleAsync(CancellationToken.None);
        registryClient.DropCalls.ShouldBe(4);
        registryClient.LastDropCheckpointLsn.ShouldBe(0x900UL);
        registryClient.LastDropExpectedSystemIdentifier.ShouldBe(999L);
        registryClient.LastDropExpectedTimeline.ShouldBe(3);

        // 4. При бесконечном хвосте цикл ограничен MaxDropsPerCycle (не зависает навсегда)
        registryClient.DropResult = 1;
        await worker.RunCycleAsync(CancellationToken.None);
        registryClient.DropCalls.ShouldBe(4 + OutboxPartitionMaintenanceWorker.MaxDropsPerCycle);
    }

    [Fact]
    public async Task MaintenanceWorker_StandbyOrSqlError_DoesNotThrow()
    {
        var registryClient = new RecordingPartitionRegistryClient { ThrowOnEnsure = new InvalidOperationException("transient") };
        var catalog = new FakeSlotCatalog(inRecovery: true);
        var prometheus = new CollectorRegistry();
        var metrics = new OutboxMetrics(prometheus, slotName: "it_slot");

        var worker = new OutboxPartitionMaintenanceWorker(
            registryClient,
            catalog,
            new ReplicationProgress(),
            Options.Create(new PartitionOptions { Enabled = true }),
            TimeProvider.System,
            metrics,
            NullLogger<OutboxPartitionMaintenanceWorker>.Instance);

        await worker.RunCycleAsync(CancellationToken.None);
        registryClient.EnsureCalls.ShouldBe(0);

        catalog.InRecovery = false;
        await worker.RunCycleAsync(CancellationToken.None);
        var exported = await MetricsExport.ExportAsync(prometheus);
        exported.ShouldContain("outbox_processor_errors_total{slot=\"it_slot\"} 1");
    }

    [Fact]
    public async Task PublishRecoveryBatch_CommitsAtomically_SkipsMalformedHeaders_AndHandlesFencingWithoutPendingLeak()
    {
        var prometheus = new CollectorRegistry();
        var metrics = new OutboxMetrics(prometheus, slotName: "it_slot");
        var producer = new FakeProducer();
        var publisher = CreatePublisher(producer, metrics, new ReplicationProgress());

        var batch = new[]
        {
            CreateMessage(1, new DateTime(2026, 12, 8, 12, 0, 1, DateTimeKind.Utc)),
            CreateMessage(2, new DateTime(2026, 12, 8, 12, 0, 2, DateTimeKind.Utc)),
        };

        var published = await publisher.PublishRecoveryBatchAsync(batch, CancellationToken.None);
        published.ShouldBe(2);

        producer.Produced.Count.ShouldBe(2);
        producer.Produced.ShouldAllBe(item => item.Message.Timestamp.Equals(Timestamp.Default));
        producer.TransactionCalls.ShouldBe(["begin", "commit"]);
        var exported = await MetricsExport.ExportAsync(prometheus);
        exported.ShouldContain("outbox_processor_sent_messages_total{slot=\"it_slot\"} 2");
        exported.ShouldContain("outbox_processor_pending_events_current{slot=\"it_slot\"} 0");

        // Битые headers (не JSON и null-значение заголовка) пропускаются до BeginTransaction
        var mixedRegistry = new CollectorRegistry();
        var mixedMetrics = new OutboxMetrics(mixedRegistry, slotName: "it_slot");
        var malformedLogger = new RecordingLogger<MalformedMessageHandler>();
        var mixedProducer = new FakeProducer();
        var mixedPublisher = CreatePublisher(mixedProducer, mixedMetrics, new ReplicationProgress(), malformedLogger: malformedLogger);
        var mixed = new[]
        {
            CreateMessage(10, DateTime.UtcNow, headers: "not-json"),
            CreateMessage(11, new DateTime(2026, 12, 8, 12, 0, 3, DateTimeKind.Utc)),
            CreateMessage(12, DateTime.UtcNow, headers: "{\"x\":null}"),
            CreateMessage(13, new DateTime(2026, 12, 8, 12, 0, 4, DateTimeKind.Utc)),
        };

        var mixedPublished = await mixedPublisher.PublishRecoveryBatchAsync(mixed, CancellationToken.None);

        mixedPublished.ShouldBe(2);
        mixedProducer.Produced
            .Select(produced => Encoding.UTF8.GetString(produced.Message.Key))
            .ToList()
            .ShouldBe(["k11", "k13"]);
        mixedProducer.TransactionCalls.ShouldBe(["begin", "commit"]);
        malformedLogger.Entries.Count(entry => entry.Level == LogLevel.Error).ShouldBe(2);
        var mixedExported = await MetricsExport.ExportAsync(mixedRegistry);
        mixedExported.ShouldContain("outbox_skipped_messages_total{slot=\"it_slot\",reason=\"headers\"} 2");
        mixedExported.ShouldContain("outbox_processor_sent_messages_total{slot=\"it_slot\"} 2");

        // Пачка целиком из битых headers — без транзакции Kafka
        var noneProducer = new FakeProducer();
        var nonePublisher = CreatePublisher(noneProducer, new OutboxMetrics(new CollectorRegistry(), slotName: "it_slot"), new ReplicationProgress());
        var none = await nonePublisher.PublishRecoveryBatchAsync(
            [CreateMessage(14, DateTime.UtcNow, headers: "not-json")],
            CancellationToken.None);
        none.ShouldBe(0);
        noneProducer.TransactionCalls.ShouldBeEmpty();
        noneProducer.Produced.ShouldBeEmpty();

        // При fencing на CommitTransaction — LeadershipLostException, abort, 0 sent и 0 утёкших pending_events
        var fencedProducer = new FakeProducer
        {
            OnCommit = static () => new KafkaException(new Error(ErrorCode.ProducerFenced)),
        };
        var fencedRegistry = new CollectorRegistry();
        var fencedMetrics = new OutboxMetrics(fencedRegistry, slotName: "it_slot");
        var fencedPublisher = CreatePublisher(fencedProducer, fencedMetrics, new ReplicationProgress());

        await Should.ThrowAsync<LeadershipLostException>(
            () => fencedPublisher.PublishRecoveryBatchAsync(batch, CancellationToken.None));

        fencedProducer.TransactionCalls.ShouldContain("abort");
        var fencedExported = await MetricsExport.ExportAsync(fencedRegistry);
        fencedExported.ShouldContain("outbox_processor_pending_events_current{slot=\"it_slot\"} 0");
        fencedExported.ShouldNotContain("outbox_processor_sent_messages_total{slot=\"it_slot\"} 2");

        // Синхронный ProducerFenced прямо из ProduceAsync — тоже LeadershipLostException (не глотается)
        var syncFencedProducer = new FakeProducer((_, _) =>
            throw new KafkaException(new Error(ErrorCode.ProducerFenced)));
        var syncFencedRegistry = new CollectorRegistry();
        var syncFencedMetrics = new OutboxMetrics(syncFencedRegistry, slotName: "it_slot");
        var syncFencedPublisher = CreatePublisher(syncFencedProducer, syncFencedMetrics, new ReplicationProgress());

        await Should.ThrowAsync<LeadershipLostException>(
            () => syncFencedPublisher.PublishRecoveryBatchAsync(batch, CancellationToken.None));

        syncFencedProducer.TransactionCalls.ShouldContain("abort");
        var syncFencedExported = await MetricsExport.ExportAsync(syncFencedRegistry);
        syncFencedExported.ShouldContain("outbox_processor_pending_events_current{slot=\"it_slot\"} 0");
    }

    [Theory]
    [InlineData(ErrorCode.Local_Fenced)]
    [InlineData(ErrorCode.ProducerFenced)]
    public async Task PublishRecoveryBatch_CommitFenced_ThrowsLeadershipLost(ErrorCode code)
    {
        var registry = new CollectorRegistry();
        var producer = new FakeProducer { OnCommit = () => new KafkaException(new Error(code)) };
        var publisher = CreatePublisher(producer, new OutboxMetrics(registry, slotName: "it_slot"), new ReplicationProgress());

        await Should.ThrowAsync<LeadershipLostException>(
            () => publisher.PublishRecoveryBatchAsync([CreateMessage(1, DateTime.UtcNow)], CancellationToken.None));

        producer.TransactionCalls.ShouldBe(["begin", "commit", "abort"]);
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_pending_events_current{slot=\"it_slot\"} 0");
    }

    [Fact]
    public async Task PublishRecoveryBatch_FencedWhileIdle_ThrowsLeadershipLost()
    {
        // последовательность реального клиента простаивающего продюсера: очередь очищена,
        // код fencing отвечает только откат
        var registry = new CollectorRegistry();
        var producer = new FakeProducer((_, _) => Task.FromException<DeliveryResult<byte[], byte[]>>(
            new ProduceException<byte[], byte[]>(new Error(ErrorCode.Local_PurgeQueue), new DeliveryResult<byte[], byte[]>())))
        {
            OnAbort = static () => new KafkaException(new Error(ErrorCode.Local_Fenced)),
        };
        var publisher = CreatePublisher(producer, new OutboxMetrics(registry, slotName: "it_slot"), new ReplicationProgress());

        await Should.ThrowAsync<LeadershipLostException>(
            () => publisher.PublishRecoveryBatchAsync([CreateMessage(1, DateTime.UtcNow)], CancellationToken.None));

        producer.TransactionCalls.ShouldBe(["begin", "abort"]);
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_pending_events_current{slot=\"it_slot\"} 0");
    }

    [Theory]
    [InlineData(ErrorCode.Local_Fenced)]
    [InlineData(ErrorCode.ProducerFenced)]
    public async Task PublishRecoveryBatch_BeginFenced_ThrowsLeadershipLostWithoutAbort(ErrorCode code)
    {
        var producer = new FakeProducer { OnBegin = () => new KafkaException(new Error(code)) };
        var publisher = CreatePublisher(producer, new OutboxMetrics(new CollectorRegistry(), slotName: "it_slot"), new ReplicationProgress());

        await Should.ThrowAsync<LeadershipLostException>(
            () => publisher.PublishRecoveryBatchAsync([CreateMessage(1, DateTime.UtcNow)], CancellationToken.None));

        producer.Produced.ShouldBeEmpty();
        producer.TransactionCalls.ShouldBeEmpty();
    }

    [Theory]
    [InlineData(ErrorCode.Local_Conflict)]
    [InlineData(ErrorCode.Local_State)]
    public async Task PublishRecoveryBatch_BeginFailsWithoutFencing_RequiresProducerRecovery(ErrorCode code)
    {
        var producer = new FakeProducer { OnBegin = () => new KafkaException(new Error(code)) };
        var publisher = CreatePublisher(producer, new OutboxMetrics(new CollectorRegistry(), slotName: "it_slot"), new ReplicationProgress());

        var exception = await Should.ThrowAsync<ProducerRecoveryRequiredException>(
            () => publisher.PublishRecoveryBatchAsync([CreateMessage(1, DateTime.UtcNow)], CancellationToken.None));

        Fencing.IsFenced(exception.InnerException!).ShouldBeFalse();
        producer.Produced.ShouldBeEmpty();
        producer.TransactionCalls.ShouldBeEmpty();
    }

    [Fact]
    public async Task PublishRecoveryBatch_AbortFailsWithoutFencing_RequiresProducerRecovery()
    {
        // последовательность реального клиента при недоступном координаторе: commit требует отката,
        // откат не завершается («Timed out waiting for operation to finish, retry call to resume»)
        var registry = new CollectorRegistry();
        var producer = new FakeProducer
        {
            OnCommit = static () => new KafkaTxnRequiresAbortException(new Error(ErrorCode.Local_TimedOut)),
            OnAbort = static () => new KafkaRetriableException(new Error(ErrorCode.Local_TimedOut)),
        };
        var publisher = CreatePublisher(producer, new OutboxMetrics(registry, slotName: "it_slot"), new ReplicationProgress());

        var exception = await Should.ThrowAsync<ProducerRecoveryRequiredException>(
            () => publisher.PublishRecoveryBatchAsync([CreateMessage(1, DateTime.UtcNow)], CancellationToken.None));

        exception.TransactionError.ShouldBeOfType<KafkaTxnRequiresAbortException>();
        producer.TransactionCalls.ShouldBe(["begin", "commit", "abort"]);
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_pending_events_current{slot=\"it_slot\"} 0");
    }

    private static OutboxPublisher CreatePublisher(
        IProducer<byte[], byte[]> producer,
        OutboxMetrics metrics,
        ReplicationProgress progress,
        int retryDelaySeconds = 1,
        ILogger<MalformedMessageHandler>? malformedLogger = null)
    {
        var processorOptions = Options.Create(new ProcessorOptions
        {
            BatchSize = 10,
            RetryDelaySeconds = retryDelaySeconds,
            CheckpointIntervalSeconds = 1,
        });
        return new OutboxPublisher(
            producer,
            processorOptions,
            TimeProvider.System,
            metrics,
            progress,
            new CheckpointStore(
                producer,
                Options.Create(new KafkaOptions()),
                Options.Create(new ReplicationOptions { SlotName = "it_slot" }),
                TimeProvider.System,
                NullLogger<CheckpointStore>.Instance),
            new MalformedMessageHandler(metrics, malformedLogger ?? NullLogger<MalformedMessageHandler>.Instance),
            NullLogger<OutboxPublisher>.Instance);
    }

    private static OutboxMessage CreateMessage(long id, DateTime createdAtUtc, string headers = "{}") =>
        new()
        {
            Id = id,
            Topic = "orders.events",
            Key = Encoding.UTF8.GetBytes($"k{id}"),
            Body = Encoding.UTF8.GetBytes($"{{\"id\":{id}}}"),
            Headers = headers,
            CreatedAt = createdAtUtc,
        };

    private sealed class FakeSlotCatalog(bool inRecovery) : IOutboxSlotCatalog
    {
        public bool InRecovery { get; set; } = inRecovery;

        public Task<SlotCatalogEntry?> FindSlotAsync(CancellationToken cancellationToken) =>
            Task.FromResult<SlotCatalogEntry?>(new SlotCatalogEntry("pgoutput", true, "reserved"));

        public Task<bool> IsInRecoveryAsync(CancellationToken cancellationToken) => Task.FromResult(InRecovery);
    }

    private sealed class RecordingPartitionRegistryClient : IPartitionRegistryClient
    {
        private int _ensureCalls;
        private int _sealCalls;
        private int _dropCalls;

        public PartitionEnsureResult EnsureResult { get; set; } = new(0, 48);

        public int SealResult { get; set; }

        public int DropResult { get; set; }

        public Queue<int>? DropSequence { get; set; }

        public Exception? ThrowOnEnsure { get; set; }

        public int EnsureCalls => Volatile.Read(ref _ensureCalls);

        public int SealCalls => Volatile.Read(ref _sealCalls);

        public int DropCalls => Volatile.Read(ref _dropCalls);

        public ulong? LastDropCheckpointLsn { get; private set; }

        public long? LastDropExpectedSystemIdentifier { get; private set; }

        public int? LastDropExpectedTimeline { get; private set; }

        public Task<PartitionEnsureResult> EnsurePartitionsAsync(int precreateHours, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _ensureCalls);
            if (ThrowOnEnsure is not null)
            {
                throw ThrowOnEnsure;
            }

            return Task.FromResult(EnsureResult);
        }

        public Task<int> SealClosedPartitionsAsync(int sealGraceMinutes, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _sealCalls);
            return Task.FromResult(SealResult);
        }

        public Task<int> DropDeliveredPartitionsAsync(
            ulong checkpointLsn,
            long expectedSystemIdentifier,
            int expectedTimeline,
            int retentionHours,
            CancellationToken cancellationToken)
        {
            LastDropCheckpointLsn = checkpointLsn;
            LastDropExpectedSystemIdentifier = expectedSystemIdentifier;
            LastDropExpectedTimeline = expectedTimeline;
            Interlocked.Increment(ref _dropCalls);
            if (DropSequence is { Count: > 0 })
            {
                return Task.FromResult(DropSequence.Dequeue());
            }

            return Task.FromResult(DropResult);
        }
    }
}
