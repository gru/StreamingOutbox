using System.Text;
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
public sealed class MalformedDataPipelineTests(IntegrationFixture fixture)
{
    // heartbeat заведомо не сработает за тест: позицию может продвинуть только пропуск некорректных данных
    private const int DisabledHeartbeatSeconds = 3600;

    private static readonly byte[] MalformedFrame = [(byte)'X', (byte)'B', (byte)'Y', 0x01, 0, 0, 0, 1];

    [Fact]
    public async Task MalformedFrameOnlyTransaction_AdvancesPosition_WithoutEventsOrHeartbeat()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var pipeline = await StartPipelineAsync(cts.Token);
        try
        {
            await fixture.ExecuteAsync("SELECT pg_logical_emit_message(true, $1, $2)", pipeline.Prefix, MalformedFrame);

            await AssertPositionAdvancedAsync(pipeline);
            await AssertOnlySkippedAsync(pipeline, "frame");
        }
        finally
        {
            await StopAsync(pipeline, cts);
        }
    }

    [Fact]
    public async Task MalformedHeadersOnlyTransaction_SkipsMessageAndAdvancesPosition_WithoutEventsOrHeartbeat()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var pipeline = await StartPipelineAsync(cts.Token);
        try
        {
            await fixture.EmitOutboxMessagesAsync(pipeline.Prefix, CreateEvent(pipeline.EventsTopic, 1, "not-json"));

            await AssertPositionAdvancedAsync(pipeline);
            await AssertOnlySkippedAsync(pipeline, "headers");
        }
        finally
        {
            await StopAsync(pipeline, cts);
        }
    }

    [Fact]
    public async Task MalformedDataAmongEvents_OnlyWellFormedMessagesAreDelivered()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var pipeline = await StartPipelineAsync(cts.Token);
        try
        {
            // транзакция: валидный кадр + битый кадр
            await fixture.EmitFramesInTransactionAsync(
                pipeline.Prefix,
                WalOutboxFrameCodec.Encode([CreateEvent(pipeline.EventsTopic, 1)]),
                MalformedFrame);

            await fixture.EmitOutboxMessagesAsync(pipeline.Prefix, CreateEvent(pipeline.EventsTopic, 2, "{\"x\":null}"));

            await fixture.EmitOutboxMessagesAsync(pipeline.Prefix, CreateEvent(pipeline.EventsTopic, 3));

            var delivered = await Wait.UntilAsync(async () =>
            {
                var exported = await MetricsExport.ExportAsync(pipeline.Registry);
                return MetricsExport.ReadValue(exported, "outbox_processor_sent_messages_total", pipeline.SlotName) >= 2;
            }, TimeSpan.FromSeconds(30));
            delivered.ShouldBeTrue();

            fixture.ConsumeTopic(pipeline.EventsTopic, expected: 2, idleWindow: TimeSpan.FromSeconds(2))
                .Select(result => Encoding.UTF8.GetString(result.Message.Key))
                .ToList()
                .ShouldBe(["key-1", "key-3"], ignoreOrder: true);

            var text = await MetricsExport.ExportAsync(pipeline.Registry);
            MetricsExport.ReadValue(text, "outbox_skipped_messages_total", pipeline.SlotName, "frame").ShouldBe(1);
            MetricsExport.ReadValue(text, "outbox_skipped_messages_total", pipeline.SlotName, "headers").ShouldBe(1);
        }
        finally
        {
            await StopAsync(pipeline, cts);
        }
    }

    // checkpoint и confirmed_flush слота ушли дальше стартовой позиции
    private async Task AssertPositionAdvancedAsync(RunningPipeline pipeline)
    {
        var checkpoint = await Wait.UntilCheckpointAsync(pipeline.CheckpointStore, greaterThan: pipeline.ConfirmedBefore);
        checkpoint.ShouldNotBeNull();

        var confirmed = await Wait.UntilAsync(
            async () => LsnText.TryParse((await fixture.GetSlotsAsync(pipeline.SlotName)).Single().ConfirmedFlushLsn)
                > pipeline.ConfirmedBefore,
            TimeSpan.FromSeconds(30));
        confirmed.ShouldBeTrue();
    }

    // в топике событий пусто; единственное, что произошло, — один пропуск некорректных данных
    private async Task AssertOnlySkippedAsync(RunningPipeline pipeline, string reason)
    {
        fixture.ConsumeTopic(pipeline.EventsTopic, expected: 0, idleWindow: TimeSpan.FromSeconds(2)).ShouldBeEmpty();

        var text = await MetricsExport.ExportAsync(pipeline.Registry);
        MetricsExport.ReadValue(text, "outbox_skipped_messages_total", pipeline.SlotName, reason).ShouldBe(1);
        MetricsExport.ReadValue(text, "outbox_processor_errors_total", pipeline.SlotName).ShouldBe(1);
        MetricsExport.ReadValue(text, "outbox_processor_sent_messages_total", pipeline.SlotName).ShouldBeNull();
        MetricsExport.ReadValue(text, "outbox_heartbeats_total", pipeline.SlotName).ShouldBeNull();
    }

    private async Task<RunningPipeline> StartPipelineAsync(CancellationToken cancellationToken)
    {
        var publicationName = IntegrationFixture.NewName();
        await fixture.CreateEmptyPublicationAsync(publicationName);
        var slotName = IntegrationFixture.NewName();
        await fixture.CreateLogicalSlotAsync(slotName);
        var confirmedBefore = LsnText.TryParse((await fixture.GetSlotsAsync(slotName)).Single().ConfirmedFlushLsn);
        confirmedBefore.ShouldNotBeNull();
        var checkpointTopic = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(checkpointTopic);
        var eventsTopic = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(eventsTopic);
        var prefix = IntegrationFixture.NewName();

        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName);
        var progress = await fixture.CreateReplicationProgressAsync();
        var processorOptions = Options.Create(new ProcessorOptions
        {
            CheckpointIntervalSeconds = 1,
            HeartbeatIntervalSeconds = DisabledHeartbeatSeconds,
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

        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16) { SingleWriter = true });
        return new RunningPipeline(
            slotName,
            eventsTopic,
            prefix,
            registry,
            checkpointStore,
            confirmedBefore.Value,
            channel,
            reader.ReadAsync(channel.Writer, cancellationToken),
            publisher.PublishAsync(channel.Reader, CancellationToken.None));
    }

    private static async Task StopAsync(RunningPipeline pipeline, CancellationTokenSource cts)
    {
        await cts.CancelAsync();
        await Wait.SwallowAsync(pipeline.Reading);
        pipeline.Channel.Writer.TryComplete();
        await pipeline.Publishing;
    }

    private static OutboxMessage CreateEvent(string topic, long id, string headers = "{}") =>
        new()
        {
            Id = id,
            Topic = topic,
            Key = Encoding.UTF8.GetBytes($"key-{id}"),
            Body = Encoding.UTF8.GetBytes($"body-{id}"),
            Headers = headers,
            CreatedAt = DateTime.UtcNow,
        };

    private sealed record RunningPipeline(
        string SlotName,
        string EventsTopic,
        string Prefix,
        CollectorRegistry Registry,
        CheckpointStore CheckpointStore,
        ulong ConfirmedBefore,
        Channel<OutboxMessage> Channel,
        Task Reading,
        Task Publishing);
}
