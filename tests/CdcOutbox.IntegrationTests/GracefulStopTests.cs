using System.Globalization;
using System.Text;
using System.Threading.Channels;
using CdcOutbox.Core;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Processing;
using CdcOutbox.Core.Replication;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Prometheus;
using Shouldly;
using Xunit;

namespace CdcOutbox.IntegrationTests;

[Collection("integration")]
public sealed class GracefulStopTests(IntegrationFixture fixture)
{
    private const int PoisonBodyBytes = 1_100_000;
    private const int HealedMessageMaxBytes = 2_000_000;
    private const int ParkedRetryDelaySeconds = 30;

    [Fact]
    public async Task Stop_WaitsFinalCheckpointAndConfirmsSlotBeforeClosing()
    {
        var publicationName = IntegrationFixture.NewName();
        await fixture.CreateEmptyPublicationAsync(publicationName);
        var slotName = IntegrationFixture.NewName();
        await fixture.CreateLogicalSlotAsync(slotName);
        var checkpointTopic = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(checkpointTopic);
        var eventsTopic = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(eventsTopic, partitions: 3);
        var prefix = IntegrationFixture.NewName();

        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName);
        var progress = await fixture.CreateReplicationProgressAsync();
        // каденция заведомо не срабатывает за тест: checkpoint первого батча —
        // немедленное первое сохранение, второго — только финальное при остановке
        var processorOptions = Options.Create(new ProcessorOptions
        {
            CheckpointIntervalSeconds = 3600,
            HeartbeatIntervalSeconds = 3600,
            RetryDelaySeconds = 1,
            BatchSize = 500,
            QueueCapacity = 16,
            FinalCheckpointWaitSeconds = 15,
        });
        var reader = fixture.CreateReader(publicationName, prefix, slotName, processorOptions, progress, metrics);
        var checkpointStore = fixture.CreateCheckpointStore(slotName, checkpointTopic);
        var publisher = new OutboxPublisher(
            fixture.TransactionalProducer,
            processorOptions,
            TimeProvider.System,
            metrics,
            progress,
            checkpointStore,
            fixture.CreateMalformedMessageHandler(metrics),
            NullLogger<OutboxPublisher>.Instance);

        using var readingCts = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        using var publisherCts = new CancellationTokenSource();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16) { SingleWriter = true });
        var reading = reader.ReadAsync(channel.Writer, readingCts.Token);
        var publishing = publisher.PublishAsync(channel.Reader, publisherCts.Token);

        // первый батч: checkpoint сохраняется немедленно и подтверждается живым циклом
        await fixture.EmitOutboxMessagesAsync(
            prefix,
            IntegrationFixture.SingleByteMessage(eventsTopic, 1),
            IntegrationFixture.SingleByteMessage(eventsTopic, 2));
        fixture.ConsumeTopic(eventsTopic, expected: 2, idleWindow: TimeSpan.FromSeconds(2));
        var firstCheckpoint = await Wait.UntilCheckpointAsync(checkpointStore);
        firstCheckpoint.ShouldNotBeNull();

        // второй батч: его прогресс подтверждается только финальным сохранением
        await fixture.EmitOutboxMessagesAsync(prefix, IntegrationFixture.SingleByteMessage(eventsTopic, 3));
        fixture.ConsumeTopic(eventsTopic, expected: 3, idleWindow: TimeSpan.FromSeconds(2));
        var delivered = await Wait.UntilAsync(
            async () => (await MetricsExport.ExportAsync(registry))
                .Contains($"outbox_processor_sent_messages_total{{slot=\"{slotName}\"}} 3"),
            TimeSpan.FromSeconds(30));
        delivered.ShouldBeTrue();

        // отмена ридера — штатная остановка: канал завершает ридер, публикатор дренирует
        // и сохраняет финальный checkpoint, ридер подтверждает позицию серверу
        // и только затем закрывает соединение
        await readingCts.CancelAsync();
        await Wait.SwallowAsync(reading);
        await publishing;
        await publisherCts.CancelAsync();

        var finalCheckpoint = checkpointStore.ReadLatest(CancellationToken.None);
        finalCheckpoint.ShouldNotBeNull();
        finalCheckpoint.Lsn.ShouldBeGreaterThan(firstCheckpoint.Value);

        var confirmed = await Wait.UntilAsync(async () =>
        {
            var state = (await fixture.GetSlotsAsync(slotName)).Single();
            return LsnText.TryParse(state.ConfirmedFlushLsn) is { } lsn && lsn >= finalCheckpoint.Lsn;
        }, TimeSpan.FromSeconds(30));
        confirmed.ShouldBeTrue();
    }

    [Fact]
    public async Task Stop_PoisonMessageInMiddleBatch_DoesNotConfirmPastIt()
    {
        var publicationName = IntegrationFixture.NewName();
        await fixture.CreateEmptyPublicationAsync(publicationName);
        var slotName = IntegrationFixture.NewName();
        await fixture.CreateLogicalSlotAsync(slotName);
        var checkpointTopic = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(checkpointTopic);
        var eventsTopic = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(eventsTopic, partitions: 3);
        var prefix = IntegrationFixture.NewName();

        var firstMessageLsn = await fixture.EmitOutboxMessagesAtAsync(
            prefix, RoutedMessage(eventsTopic, id: 1, partition: 0, bodyBytes: 1));
        var poisonMessageLsn = await fixture.EmitOutboxMessagesAtAsync(
            prefix, RoutedMessage(eventsTopic, id: 2, partition: 1, bodyBytes: PoisonBodyBytes));
        await fixture.EmitOutboxMessagesAtAsync(
            prefix, RoutedMessage(eventsTopic, id: 3, partition: 2, bodyBytes: 1));

        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName);
        var progress = await fixture.CreateReplicationProgressAsync();
        var logger = new RecordingLogger<OutboxPublisher>();
        var checkpointStore = fixture.CreateCheckpointStore(slotName, checkpointTopic);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16) { SingleWriter = true });
        var reading = fixture
            .CreateReader(publicationName, prefix, slotName, CreateProcessorOptions(ParkedRetryDelaySeconds), progress, metrics)
            .ReadAsync(channel.Writer, cts.Token);

        var read = await Wait.UntilAsync(async () =>
        {
            var text = await MetricsExport.ExportAsync(registry);
            return MetricsExport.ReadValue(text, "outbox_processor_read_messages_current", slotName) == 3;
        }, TimeSpan.FromSeconds(30));
        read.ShouldBeTrue();

        var publishing = CreatePublisher(
                fixture.TransactionalProducer,
                CreateProcessorOptions(ParkedRetryDelaySeconds),
                metrics,
                progress,
                checkpointStore,
                logger)
            .PublishAsync(channel.Reader, cts.Token);
        var failed = await Wait.UntilAsync(async () =>
        {
            var text = await MetricsExport.ExportAsync(registry);
            return MetricsExport.ReadValue(text, "outbox_processor_errors_total", slotName) >= 1
                && MetricsExport.ReadValue(text, "outbox_processor_sent_messages_total", slotName) == 2
                && progress.DeliveredPosition > 0;
        }, TimeSpan.FromSeconds(30));
        failed.ShouldBeTrue();
        var deliveryReportFailed = logger.Entries.Any(entry => entry.Level == LogLevel.Error
            && entry.Message.Contains("Подтверждение доставки сообщения 2 в топик", StringComparison.Ordinal));
        deliveryReportFailed.ShouldBeTrue();

        await cts.CancelAsync();
        await Wait.SwallowAsync(reading);
        await publishing;

        var finalCheckpoint = checkpointStore.ReadLatest(CancellationToken.None);
        finalCheckpoint.ShouldNotBeNull();
        finalCheckpoint.Lsn.ShouldBe(progress.DeliveredPosition);
        finalCheckpoint.Lsn.ShouldBeGreaterThan(firstMessageLsn);
        finalCheckpoint.Lsn.ShouldBeLessThan(poisonMessageLsn);

        var confirmed = await Wait.UntilAsync(async () =>
        {
            var state = (await fixture.GetSlotsAsync(slotName)).Single();
            return LsnText.TryParse(state.ConfirmedFlushLsn) is { } lsn
                && lsn >= finalCheckpoint.Lsn
                && lsn < poisonMessageLsn;
        }, TimeSpan.FromSeconds(30));
        confirmed.ShouldBeTrue();

        ConsumedKeys(fixture.ConsumeTopic(eventsTopic, expected: 2, idleWindow: TimeSpan.FromSeconds(2)))
            .ShouldBe(new List<string> { "1", "3" });

        await fixture.AdminClient.IncrementalAlterConfigsAsync(new Dictionary<ConfigResource, List<ConfigEntry>>
        {
            [new ConfigResource { Type = ResourceType.Topic, Name = eventsTopic }] =
            [
                new ConfigEntry
                {
                    Name = "max.message.bytes",
                    Value = HealedMessageMaxBytes.ToString(CultureInfo.InvariantCulture),
                },
            ],
        });
        using var healedProducer = new ProducerBuilder<byte[], byte[]>(new ProducerConfig
        {
            BootstrapServers = fixture.BuildOptions<KafkaOptions>(KafkaOptions.ConfigurationSection).Value.BootstrapServers,
            TransactionalId = $"it-transactional-{Guid.NewGuid():N}",
            MessageMaxBytes = HealedMessageMaxBytes,
        }).Build();
        healedProducer.InitTransactions(TimeSpan.FromSeconds(30));

        var restartRegistry = new CollectorRegistry();
        var restartMetrics = new OutboxMetrics(restartRegistry, slotName);
        var restartProgress = await fixture.CreateReplicationProgressAsync();
        var restartOptions = CreateProcessorOptions(retryDelaySeconds: 1);
        var restartStore = new CheckpointStore(
            healedProducer,
            fixture.BuildOptions<KafkaOptions>(
                KafkaOptions.ConfigurationSection,
                (KafkaOptions.ConfigurationSection + ":CheckpointTopic", checkpointTopic)),
            Options.Create(new ReplicationOptions { SlotName = slotName }),
            TimeProvider.System,
            NullLogger<CheckpointStore>.Instance);
        using var restartCts = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var restartChannel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16) { SingleWriter = true });
        var restartReading = fixture
            .CreateReader(publicationName, prefix, slotName, restartOptions, restartProgress, restartMetrics)
            .ReadAsync(restartChannel.Writer, restartCts.Token);
        var restartPublishing = CreatePublisher(
                healedProducer,
                restartOptions,
                restartMetrics,
                restartProgress,
                restartStore,
                NullLogger<OutboxPublisher>.Instance)
            .PublishAsync(restartChannel.Reader, restartCts.Token);

        ConsumedKeys(fixture.ConsumeTopic(
                eventsTopic, expected: 4, idleWindow: TimeSpan.FromSeconds(2), fetchMessageMaxBytes: HealedMessageMaxBytes))
            .ShouldBe(new List<string> { "1", "2", "3", "3" });
        var restartText = await MetricsExport.ExportAsync(restartRegistry);
        MetricsExport.ReadValue(restartText, "outbox_processor_read_messages_current", slotName).ShouldBe(2);

        await restartCts.CancelAsync();
        await Wait.SwallowAsync(restartReading);
        await restartPublishing;
    }

    private static IOptions<ProcessorOptions> CreateProcessorOptions(int retryDelaySeconds) =>
        Options.Create(new ProcessorOptions
        {
            CheckpointIntervalSeconds = 3600,
            HeartbeatIntervalSeconds = 3600,
            RetryDelaySeconds = retryDelaySeconds,
            BatchSize = 500,
            QueueCapacity = 16,
            FinalCheckpointWaitSeconds = 15,
        });

    private static OutboxPublisher CreatePublisher(
        IProducer<byte[], byte[]> producer,
        IOptions<ProcessorOptions> processorOptions,
        OutboxMetrics metrics,
        ReplicationProgress progress,
        CheckpointStore checkpointStore,
        ILogger<OutboxPublisher> logger) =>
        new(
            producer,
            processorOptions,
            TimeProvider.System,
            metrics,
            progress,
            checkpointStore,
            new MalformedMessageHandler(metrics, NullLogger<MalformedMessageHandler>.Instance),
            logger);

    private static OutboxMessage RoutedMessage(string topic, long id, int partition, int bodyBytes) =>
        new()
        {
            Id = id,
            Topic = topic,
            Key = Encoding.UTF8.GetBytes(id.ToString(CultureInfo.InvariantCulture)),
            Body = new byte[bodyBytes],
            Headers = "{}",
            Partition = partition,
            CreatedAt = DateTime.UtcNow,
        };

    private static List<string> ConsumedKeys(List<ConsumeResult<byte[], byte[]>> consumed) =>
        consumed
            .Select(result => Encoding.UTF8.GetString(result.Message.Key))
            .OrderBy(key => key, StringComparer.Ordinal)
            .ToList();
}
