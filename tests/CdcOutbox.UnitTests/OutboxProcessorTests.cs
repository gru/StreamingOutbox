using System.Threading.Channels;
using CdcOutbox.Core;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Partitions;
using CdcOutbox.Core.Processing;
using CdcOutbox.Core.Replication;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;
using Prometheus;
using Shouldly;
using Xunit;

namespace CdcOutbox.UnitTests;

public sealed class OutboxProcessorTests
{
    [Fact]
    public async Task Run_TouchesIteration_CompletesOnCancel()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var reader = new FakeSlotReader(failuresBeforeHold: 0);
        var processor = CreateProcessor(reader, metrics);
        using var cts = new CancellationTokenSource();

        var running = processor.RunAsync(cts.Token);
        await reader.Held.Task;

        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_last_iteration_timestamp_seconds{slot=\"it_slot\"}");

        await cts.CancelAsync();
        await running;

        running.IsCompletedSuccessfully.ShouldBeTrue();
    }

    [Fact]
    public async Task ReaderFailures_RegisterErrorsAndKeepRetrying()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var reader = new FakeSlotReader(failuresBeforeHold: 2);
        var processor = CreateProcessor(reader, metrics, retryDelaySeconds: 1);
        using var cts = new CancellationTokenSource();

        var running = processor.RunAsync(cts.Token);
        await reader.Held.Task;

        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_errors_total{slot=\"it_slot\"} 2");
        text.ShouldContain("outbox_slot_reconnects_total{slot=\"it_slot\"} 2");
        reader.Attempts.ShouldBe(3);

        await cts.CancelAsync();
        await running;
    }

    [Fact]
    public async Task TerminalSlotInvalidation_PartitionsDisabled_StopsProcessorAfterSingleAttempt()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var logger = new RecordingLogger<OutboxProcessor>();
        var reader = new FakeSlotReader(
            failuresBeforeHold: 0,
            failure: new PostgresException(
                "logical replication slot \"outbox_slot\" has been invalidated due to WAL removal",
                "ERROR", "ERROR", PostgresErrorCodes.ObjectNotInPrerequisiteState));
        var processor = CreateProcessor(reader, metrics, logger: logger, partitionsEnabled: false);
        using var cts = new CancellationTokenSource();

        var running = processor.RunAsync(cts.Token);
        var stopped = await TestWait.WaitForAsync(
            () => logger.Entries.Any(entry => entry.Level == LogLevel.Critical),
            TimeSpan.FromSeconds(10));

        stopped.ShouldBeTrue();
        reader.Attempts.ShouldBe(1);
        var failure = await TestAssert.AssertThrowsAsync<InvalidOperationException>(running);
        failure.ShouldNotBeNull();
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_errors_total{slot=\"it_slot\"} 1");
    }

    [Fact]
    public async Task SlotInvalidation_PartitionsEnabled_RequestsRecovery()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var reader = new FakeSlotReader(
            failuresBeforeHold: 0,
            failure: new PostgresException(
                "can no longer get changes from replication slot \"outbox_slot\"",
                "ERROR", "ERROR", PostgresErrorCodes.ObjectNotInPrerequisiteState));
        var processor = CreateProcessor(reader, metrics, partitionsEnabled: true);
        using var cts = new CancellationTokenSource();

        var failure = await TestAssert.AssertThrowsAsync<SlotRecoveryRequiredException>(processor.RunAsync(cts.Token));

        failure.ShouldNotBeNull();
        reader.Attempts.ShouldBe(1);
    }

    [Fact]
    public async Task SlotMissing_OnPrimary_PartitionsEnabled_RequestsRecovery()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var reader = new FakeSlotReader(
            failuresBeforeHold: 0,
            failure: new PostgresException(
                "replication slot \"outbox_slot\" does not exist",
                "ERROR", "ERROR", PostgresErrorCodes.UndefinedObject));
        var catalog = new FakeSlotCatalog(inRecovery: false, slot: null);
        var processor = CreateProcessor(reader, metrics, slotCatalog: catalog, partitionsEnabled: true);
        using var cts = new CancellationTokenSource();

        var failure = await TestAssert.AssertThrowsAsync<SlotRecoveryRequiredException>(processor.RunAsync(cts.Token));

        failure.ShouldNotBeNull();
        failure.Message.ShouldContain("отсутствует");
        reader.Attempts.ShouldBe(1);
    }

    [Fact]
    public async Task SlotMissing_OnStandby_PartitionsEnabled_KeepsRetrying()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var reader = new FakeSlotReader(
            failuresBeforeHold: 1,
            transientFailure: new PostgresException(
                "replication slot \"outbox_slot\" does not exist",
                "ERROR", "ERROR", PostgresErrorCodes.UndefinedObject));
        var catalog = new FakeSlotCatalog(inRecovery: true, slot: null);
        var processor = CreateProcessor(
            reader,
            metrics,
            retryDelaySeconds: 1,
            slotCatalog: catalog,
            partitionsEnabled: true);
        using var cts = new CancellationTokenSource();

        var running = processor.RunAsync(cts.Token);
        await reader.Held.Task;
        await cts.CancelAsync();
        await running;

        reader.Attempts.ShouldBe(2);
    }

    [Fact]
    public async Task ObjectNotInPrerequisiteState_CatalogConfirmsInvalidated_RequestsRecovery()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var reader = new FakeSlotReader(
            failuresBeforeHold: 0,
            failure: new PostgresException(
                "слот недоступен (локализованное сообщение без английского слова)",
                "ERROR", "ERROR", PostgresErrorCodes.ObjectNotInPrerequisiteState));
        var catalog = new FakeSlotCatalog(
            inRecovery: false,
            slot: new SlotCatalogEntry("pgoutput", true, WalStatus: "lost", InvalidationReason: "wal_removed"));
        var processor = CreateProcessor(reader, metrics, slotCatalog: catalog, partitionsEnabled: true);
        using var cts = new CancellationTokenSource();

        var failure = await TestAssert.AssertThrowsAsync<SlotRecoveryRequiredException>(processor.RunAsync(cts.Token));

        failure.ShouldNotBeNull();
        failure.Message.ShouldContain("wal_removed");
    }

    [Fact]
    public async Task ReaderSystemIdentifierMismatch_PropagatesSlotRecoveryRequiredWithoutErrorMetric()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var reader = new FakeSlotReader(
            failuresBeforeHold: 0,
            failure: new SlotRecoveryRequiredException("Сменился system_identifier кластера на соединении репликации."));
        var processor = CreateProcessor(reader, metrics, partitionsEnabled: true);
        using var cts = new CancellationTokenSource();

        var failure = await TestAssert.AssertThrowsAsync<SlotRecoveryRequiredException>(processor.RunAsync(cts.Token));

        failure.ShouldNotBeNull();
        failure.Message.ShouldContain("system_identifier");
        var text = await MetricsExport.ExportAsync(registry);
        var errorSamples = text
            .Split('\n')
            .Where(line => line.StartsWith("outbox_processor_errors_total", StringComparison.Ordinal))
            .ToList();
        errorSamples.ShouldNotContain(line => !line.Contains("} 0"));
    }

    [Fact]
    public async Task Cancellation_DoesNotRegisterError()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var reader = new FakeSlotReader(failuresBeforeHold: 0);
        var processor = CreateProcessor(reader, metrics);
        using var cts = new CancellationTokenSource();

        var running = processor.RunAsync(cts.Token);
        await reader.Held.Task;
        await cts.CancelAsync();
        await running;

        var text = await MetricsExport.ExportAsync(registry);
        var errorSamples = text
            .Split('\n')
            .Where(line => line.StartsWith("outbox_processor_errors_total", StringComparison.Ordinal))
            .ToList();
        errorSamples.ShouldNotContain(line => !line.Contains("} 0"));
    }

    [Fact]
    public async Task ReaderMessages_ArePublishedToKafkaInTransaction()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer();
        var reader = new FakeSlotReader(failuresBeforeHold: 0, new[] { CreateMessage(1), CreateMessage(2) });
        var processor = CreateProcessor(reader, metrics, producer);
        using var cts = new CancellationTokenSource();

        var running = processor.RunAsync(cts.Token);
        await reader.Held.Task;
        await cts.CancelAsync();
        await running;

        producer.Produced.Count.ShouldBe(2);
        producer.TransactionCalls.ShouldContain("begin");
        producer.TransactionCalls.ShouldContain("commit");
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_sent_messages_total{slot=\"it_slot\"} 2");
        text.ShouldContain("outbox_processor_pending_events_current{slot=\"it_slot\"} 0");
    }

    [Fact]
    public async Task ProducerRecoveryRequired_FromPublisher_IsPropagatedNotSwallowed()
    {
        // последовательность реального клиента при недоступном координаторе: commit требует отката,
        // откат не завершается — сигнал непригодности координатор получает из цикла доставки
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer
        {
            OnCommit = static () => new KafkaTxnRequiresAbortException(new Error(ErrorCode.Local_TimedOut)),
            OnAbort = static () => new KafkaRetriableException(new Error(ErrorCode.Local_TimedOut)),
        };
        var reader = new FakeSlotReader(failuresBeforeHold: 0, new[] { CreateMessage(1) });
        var processor = CreateProcessor(reader, metrics, producer);
        using var cts = new CancellationTokenSource();

        var running = processor.RunAsync(cts.Token);

        var failure = await TestAssert.AssertThrowsAsync<ProducerRecoveryRequiredException>(running);
        failure.ShouldNotBeNull();
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_pending_events_current{slot=\"it_slot\"} 0");
    }

    private static OutboxProcessor CreateProcessor(
        FakeSlotReader reader,
        OutboxMetrics metrics,
        FakeProducer? producer = null,
        int retryDelaySeconds = 5,
        ILogger<OutboxProcessor>? logger = null,
        IOutboxSlotCatalog? slotCatalog = null,
        bool partitionsEnabled = false)
    {
        var processorOptions = Options.Create(new ProcessorOptions { RetryDelaySeconds = retryDelaySeconds });
        var partitionOptions = Options.Create(new PartitionOptions { Enabled = partitionsEnabled });
        var effectiveProducer = producer ?? new FakeProducer();
        var progress = new ReplicationProgress();
        var effectiveCatalog = slotCatalog ?? new FakeSlotCatalog(inRecovery: false, slot: new SlotCatalogEntry("pgoutput", true, "reserved"));
        var maintenanceWorker = new OutboxPartitionMaintenanceWorker(
            new NoOpPartitionRegistryClient(),
            effectiveCatalog,
            progress,
            partitionOptions,
            TimeProvider.System,
            metrics,
            NullLogger<OutboxPartitionMaintenanceWorker>.Instance);

        return new OutboxProcessor(
            reader,
            new OutboxPublisher(
                effectiveProducer,
                processorOptions,
                TimeProvider.System,
                metrics,
                progress,
                new CheckpointStore(
                    effectiveProducer,
                    Options.Create(new KafkaOptions()),
                    Options.Create(new ReplicationOptions { SlotName = "outbox_unit_slot" }),
                    TimeProvider.System,
                    NullLogger<CheckpointStore>.Instance),
                new MalformedMessageHandler(metrics, NullLogger<MalformedMessageHandler>.Instance),
                NullLogger<OutboxPublisher>.Instance),
            effectiveCatalog,
            maintenanceWorker,
            processorOptions,
            partitionOptions,
            metrics,
            logger ?? NullLogger<OutboxProcessor>.Instance);
    }

    private static OutboxMessage CreateMessage(long id) =>
        new()
        {
            Id = id,
            Topic = "orders.events",
            Key = new byte[] { (byte)id },
            Body = new byte[] { (byte)id },
            Headers = "{}",
            CreatedAt = DateTime.UtcNow,
        };

    private sealed class FakeSlotReader(
        int failuresBeforeHold,
        OutboxMessage[]? messages = null,
        Exception? failure = null,
        Exception? transientFailure = null)
        : IOutboxSlotReader
    {
        public TaskCompletionSource Held { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int Attempts { get; private set; }

        public async Task ReadAsync(ChannelWriter<OutboxMessage> output, CancellationToken cancellationToken)
        {
            Attempts++;
            if (failure is not null)
            {
                throw failure;
            }

            if (Attempts <= failuresBeforeHold)
            {
                throw transientFailure ?? new InvalidOperationException("Имитация сбоя чтения слота.");
            }

            foreach (var message in messages ?? Array.Empty<OutboxMessage>())
            {
                await output.WriteAsync(message, cancellationToken);
            }

            Held.SetResult();
            await Task.Delay(Timeout.Infinite, cancellationToken);
        }
    }

    private sealed class FakeSlotCatalog(bool inRecovery, SlotCatalogEntry? slot) : IOutboxSlotCatalog
    {
        public Task<SlotCatalogEntry?> FindSlotAsync(CancellationToken cancellationToken) => Task.FromResult(slot);

        public Task<bool> IsInRecoveryAsync(CancellationToken cancellationToken) => Task.FromResult(inRecovery);
    }

    private sealed class NoOpPartitionRegistryClient : IPartitionRegistryClient
    {
        public Task<PartitionEnsureResult> EnsurePartitionsAsync(int precreateHours, CancellationToken cancellationToken) =>
            Task.FromResult(new PartitionEnsureResult(0, precreateHours));

        public Task<int> SealClosedPartitionsAsync(int sealGraceMinutes, CancellationToken cancellationToken) =>
            Task.FromResult(0);

        public Task<int> DropDeliveredPartitionsAsync(
            ulong checkpointLsn,
            long expectedSystemIdentifier,
            int expectedTimeline,
            int retentionHours,
            CancellationToken cancellationToken) =>
            Task.FromResult(0);
    }
}
