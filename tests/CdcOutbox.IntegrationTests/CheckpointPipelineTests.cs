using System.Threading.Channels;
using CdcOutbox.Core;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Replication;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Prometheus;
using Shouldly;
using Xunit;

namespace CdcOutbox.IntegrationTests;

[Collection("integration")]
public sealed class CheckpointPipelineTests(IntegrationFixture fixture)
{
    [Fact]
    public async Task Pipeline_Delivers_SavesCheckpoint_AndAdvancesConfirmedFlush()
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
        var processorOptions = Options.Create(new ProcessorOptions
        {
            CheckpointIntervalSeconds = 1,
            HeartbeatIntervalSeconds = 3600,
            RetryDelaySeconds = 1,
            BatchSize = 500,
            QueueCapacity = 16,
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

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16) { SingleWriter = true });
        var reading = reader.ReadAsync(channel.Writer, cts.Token);
        var publishing = publisher.PublishAsync(channel.Reader, cts.Token);

        await fixture.EmitOutboxMessagesAsync(
            prefix,
            IntegrationFixture.SingleByteMessage(eventsTopic, 1),
            IntegrationFixture.SingleByteMessage(eventsTopic, 2),
            IntegrationFixture.SingleByteMessage(eventsTopic, 3));

        var consumed = fixture.ConsumeTopic(eventsTopic, expected: 3, idleWindow: TimeSpan.FromSeconds(2));
        consumed.Count.ShouldBe(3);

        var firstCheckpoint = await Wait.UntilCheckpointAsync(checkpointStore);
        firstCheckpoint.ShouldNotBeNull();

        var confirmedAdvanced = await Wait.UntilAsync(async () =>
        {
            var confirmed = LsnText.TryParse((await fixture.GetSlotsAsync(slotName)).Single().ConfirmedFlushLsn);
            return confirmed is not null && confirmed >= firstCheckpoint;
        }, TimeSpan.FromSeconds(30));
        confirmedAdvanced.ShouldBeTrue();

        await fixture.EmitOutboxMessagesAsync(
            prefix,
            IntegrationFixture.SingleByteMessage(eventsTopic, 4),
            IntegrationFixture.SingleByteMessage(eventsTopic, 5));
        fixture.ConsumeTopic(eventsTopic, expected: 5, idleWindow: TimeSpan.FromSeconds(2));

        var secondCheckpoint = await Wait.UntilCheckpointAsync(checkpointStore, greaterThan: firstCheckpoint);
        secondCheckpoint.ShouldNotBeNull();

        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain($"outbox_checkpoint_age_seconds{{slot=\"{slotName}\"}}");
        text.ShouldContain($"outbox_checkpoint_lag_bytes{{slot=\"{slotName}\"}}");

        channel.Writer.Complete();
        await publishing;
        await cts.CancelAsync();
        await Wait.SwallowAsync(reading);
    }
}
