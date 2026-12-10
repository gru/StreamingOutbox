using System.Threading.Channels;
using CdcOutbox.Core;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Processing;
using CdcOutbox.Core.Replication;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Prometheus;
using Shouldly;
using Xunit;

namespace CdcOutbox.IntegrationTests;

[Collection("integration")]
public sealed class HeartbeatPipelineTests(IntegrationFixture fixture)
{
    // 1 с — меньше каденса checkpoint (heartbeat без транзакции Kafka), 3 с — больше (checkpoint в транзакции heartbeat-батча);
    // префикс кадров с пробелами по краям — эмиттер и читатель должны сойтись на одном префиксе heartbeat
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task Heartbeat_Idle_AdvancesCheckpointAndConfirmedFlush_WithoutPublishing(int heartbeatIntervalSeconds)
    {
        var publicationName = IntegrationFixture.NewName();
        await fixture.CreateEmptyPublicationAsync(publicationName);
        var slotName = IntegrationFixture.NewName();
        await fixture.CreateLogicalSlotAsync(slotName);
        var checkpointTopic = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(checkpointTopic);
        var eventsTopic = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(eventsTopic);
        var prefix = $" {IntegrationFixture.NewName()} ";
        var confirmedBefore = LsnText.TryParse((await fixture.GetSlotsAsync(slotName)).Single().ConfirmedFlushLsn);
        confirmedBefore.ShouldNotBeNull();

        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName);
        var progress = await fixture.CreateReplicationProgressAsync();
        var processorOptions = Options.Create(new ProcessorOptions
        {
            CheckpointIntervalSeconds = 2,
            HeartbeatIntervalSeconds = heartbeatIntervalSeconds,
            RetryDelaySeconds = 1,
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

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16) { SingleWriter = true });
        var reading = reader.ReadAsync(channel.Writer, cts.Token);
        var publishing = publisher.PublishAsync(channel.Reader, cts.Token);

        // ни одного события: checkpoint растёт минимум дважды
        var firstCheckpoint = await Wait.UntilCheckpointAsync(checkpointStore);
        firstCheckpoint.ShouldNotBeNull();
        firstCheckpoint.Value.ShouldBeGreaterThan(confirmedBefore.Value);
        var secondCheckpoint = await Wait.UntilCheckpointAsync(checkpointStore, greaterThan: firstCheckpoint);
        secondCheckpoint.ShouldNotBeNull();

        var confirmed = await Wait.UntilAsync(async () =>
        {
            var state = (await fixture.GetSlotsAsync(slotName)).Single();
            return LsnText.TryParse(state.ConfirmedFlushLsn) is { } lsn && lsn >= secondCheckpoint.Value;
        }, TimeSpan.FromSeconds(30));
        confirmed.ShouldBeTrue();

        var text = await MetricsExport.ExportAsync(registry);
        MetricsExport.ReadValue(text, "outbox_heartbeats_total", slotName).ShouldNotBeNull().ShouldBeGreaterThanOrEqualTo(2);
        MetricsExport.ReadValue(text, "outbox_processor_sent_messages_total", slotName).ShouldBeNull();
        MetricsExport.ReadValue(text, "outbox_processor_read_messages_current", slotName).ShouldBeNull();
        fixture.ConsumeTopic(eventsTopic, expected: 0, idleWindow: TimeSpan.FromSeconds(2)).ShouldBeEmpty();

        channel.Writer.Complete();
        await publishing;
        await cts.CancelAsync();
        await Wait.SwallowAsync(reading);
    }

    [Fact]
    public async Task Heartbeat_ForeignSlotOrNonTransactional_IsSkipped()
    {
        var publicationName = IntegrationFixture.NewName();
        await fixture.CreateEmptyPublicationAsync(publicationName);
        var slotName = IntegrationFixture.NewName();
        await fixture.CreateLogicalSlotAsync(slotName);
        var checkpointTopic = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(checkpointTopic);
        var prefix = IntegrationFixture.NewName();

        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName);
        var progress = new ReplicationProgress();
        var processorOptions = Options.Create(new ProcessorOptions
        {
            CheckpointIntervalSeconds = 1,
            HeartbeatIntervalSeconds = 3600,
            RetryDelaySeconds = 1,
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

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16) { SingleWriter = true });
        var reading = reader.ReadAsync(channel.Writer, cts.Token);
        var publishing = publisher.PublishAsync(channel.Reader, cts.Token);

        // heartbeat чужого слота и нетранзакционный heartbeat своего — читатель пропускает
        await EmitHeartbeatAsync(transactional: true, OutboxHeartbeatEmitter.Prefix(prefix, "other_slot"));
        var skippedLsn = await EmitHeartbeatAsync(transactional: false, OutboxHeartbeatEmitter.Prefix(prefix, slotName));

        var read = await Wait.UntilAsync(() => progress.ReadPosition >= skippedLsn, TimeSpan.FromSeconds(30));
        read.ShouldBeTrue();

        checkpointStore.ReadLatest(CancellationToken.None).ShouldBeNull();
        var text = await MetricsExport.ExportAsync(registry);
        MetricsExport.ReadValue(text, "outbox_heartbeats_total", slotName).ShouldBeNull();

        channel.Writer.Complete();
        await publishing;
        await cts.CancelAsync();
        await Wait.SwallowAsync(reading);
    }

    private async Task<ulong> EmitHeartbeatAsync(bool transactional, string prefix)
    {
        var lsn = await fixture.QueryAsync(
            "SELECT pg_logical_emit_message($1, $2, 'heartbeat')::text",
            reader => LsnText.TryParse(reader.GetString(0))!.Value,
            transactional,
            prefix);
        return lsn.Single();
    }
}
