using System.Threading.Channels;
using CdcOutbox.Core;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Processing;
using CdcOutbox.Core.Replication;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Prometheus;
using Shouldly;
using Xunit;

namespace CdcOutbox.IntegrationTests;

[Collection("integration")]
public sealed class OutboxSlotReaderTests(IntegrationFixture fixture)
{
    private const string Prefix = "it_obx";

    [Fact]
    public async Task Read_DecodesWalFramesFromSlotWithoutConfirming()
    {
        var publicationName = IntegrationFixture.NewName();
        await fixture.CreateEmptyPublicationAsync(publicationName);
        var slotName = IntegrationFixture.NewName();
        await fixture.CreateLogicalSlotAsync(slotName);
        var confirmedBefore = (await fixture.GetSlotsAsync(slotName)).Single().ConfirmedFlushLsn;

        var (_, logger, _, channel, cts, reading) = StartReader(publicationName, slotName);
        using var __ = cts;

        var createdAt = new DateTime(2026, 10, 17, 6, 42, 11, 123, 450, DateTimeKind.Utc);
        await fixture.EmitOutboxMessagesAsync(
            Prefix,
            new OutboxMessage
            {
                Id = 11,
                Topic = "orders.events",
                Key = [0x0a, 0x0b, 0x0c],
                Body = [0xde, 0xad, 0xbe, 0xef],
                Headers = "{}",
                Partition = 7,
                ProducerKey = "cluster-b",
                CreatedAt = createdAt,
            },
            IntegrationFixture.CreateMessage(12, "orders.events", [0x01, 0x02], [0x03, 0x04], createdAt),
            IntegrationFixture.CreateMessage(13, "billing.events", [0x05], [0x06], createdAt));

        var messages = await ReadMessagesAsync(channel, 3, cts.Token);
        messages.Count.ShouldBe(3);

        messages.Select(message => message.Id).ShouldBe([11L, 12L, 13L]);
        messages.ShouldAllBe(message => message.Topic == "orders.events" || message.Topic == "billing.events");
        var withOptionalFields = messages.Single(message => message.Partition == 7);
        withOptionalFields.Key.ShouldBe(new byte[] { 0x0a, 0x0b, 0x0c });
        withOptionalFields.Body.ShouldBe(new byte[] { 0xde, 0xad, 0xbe, 0xef });
        withOptionalFields.Headers.ShouldBe("{}");
        withOptionalFields.ProducerKey.ShouldBe("cluster-b");
        withOptionalFields.CreatedAt.ShouldBe(createdAt);
        messages[1].Partition.ShouldBeNull();
        messages[1].ProducerKey.ShouldBeNull();

        messages.Take(2).ShouldAllBe(message => message.TransactionEndLsn == null);
        messages[^1].TransactionEndLsn.ShouldNotBeNull().ShouldBeGreaterThan(0UL);

        await cts.CancelAsync();
        await Wait.SwallowAsync(reading);

        var confirmedAfter = (await fixture.GetSlotsAsync(slotName)).Single().ConfirmedFlushLsn;
        confirmedAfter.ShouldBe(confirmedBefore);

        logger.Entries.ShouldContain(entry =>
            entry.Level == LogLevel.Information && entry.Message.Contains("декодировано") && entry.Message.Contains("3"));
        logger.Entries.ShouldNotContain(entry => entry.Level == LogLevel.Warning);
    }

    [Fact]
    public async Task Read_SkipsForeignPrefixAndNonTransactionalMessages()
    {
        var publicationName = IntegrationFixture.NewName();
        await fixture.CreateEmptyPublicationAsync(publicationName);
        var slotName = IntegrationFixture.NewName();
        await fixture.CreateLogicalSlotAsync(slotName);
        var confirmedBefore = (await fixture.GetSlotsAsync(slotName)).Single().ConfirmedFlushLsn;

        var (_, logger, _, channel, cts, reading) = StartReader(publicationName, slotName);
        using var __ = cts;

        await fixture.ExecuteAsync("SELECT pg_logical_emit_message(true, $1, '\\xdeadbeef'::bytea)", IntegrationFixture.NewName());
        await fixture.ExecuteAsync("SELECT pg_logical_emit_message(false, $1, '\\x010203'::bytea)", Prefix);
        await fixture.ExecuteAsync("SELECT pg_logical_emit_message(false, $1, '\\x00ff'::bytea)", IntegrationFixture.NewName());

        var createdAt = new DateTime(2026, 10, 17, 6, 42, 11, DateTimeKind.Utc);
        await fixture.EmitOutboxMessagesAsync(
            Prefix,
            IntegrationFixture.CreateMessage(21, "orders.events", [0x07], [0x08], createdAt),
            IntegrationFixture.CreateMessage(22, "orders.events", [0x09], [0x0a], createdAt));

        var messages = await ReadMessagesAsync(channel, 2, cts.Token);
        messages.Select(message => message.Id).ShouldBe([21L, 22L]);

        await cts.CancelAsync();
        await Wait.SwallowAsync(reading);

        var confirmedAfter = (await fixture.GetSlotsAsync(slotName)).Single().ConfirmedFlushLsn;
        confirmedAfter.ShouldBe(confirmedBefore);

        logger.Entries.ShouldNotContain(entry => entry.Level == LogLevel.Warning);
    }

    [Fact]
    public async Task Read_SkipsMalformedFrames_KeepsSessionAndDeliversWellFormed()
    {
        var publicationName = IntegrationFixture.NewName();
        await fixture.CreateEmptyPublicationAsync(publicationName);
        var slotName = IntegrationFixture.NewName();
        await fixture.CreateLogicalSlotAsync(slotName);

        var malformedLogger = new RecordingLogger<MalformedMessageHandler>();
        var (_, logger, registry, channel, cts, reading) = StartReader(publicationName, slotName, malformedLogger);
        var createdAt = new DateTime(2026, 10, 17, 6, 42, 11, DateTimeKind.Utc);

        // транзакция: валидный кадр + кадр с обрывом во втором сообщении
        var wellFormed = new[]
        {
            IntegrationFixture.CreateMessage(31, "orders.events", [0x03], [0x13], createdAt),
            IntegrationFixture.CreateMessage(32, "orders.events", [0x04], [0x14], createdAt),
        };
        var laterMessages = new[]
        {
            IntegrationFixture.CreateMessage(41, "orders.events", [0x01], [0x11], createdAt),
            IntegrationFixture.CreateMessage(42, "orders.events", [0x02], [0x12], createdAt),
        };
        var truncated = WalOutboxFrameCodec.Encode(laterMessages)[..^10];
        await fixture.EmitFramesInTransactionAsync(Prefix, WalOutboxFrameCodec.Encode(wellFormed), truncated);

        // транзакция только из кадра с чужой сигнатурой
        await fixture.ExecuteAsync(
            "SELECT pg_logical_emit_message(true, $1, $2)",
            Prefix,
            new byte[] { (byte)'X', (byte)'B', (byte)'Y', 0x01, 0, 0, 0, 1 });

        // следующая валидная транзакция — та же сессия чтения
        await fixture.EmitOutboxMessagesAsync(
            Prefix,
            IntegrationFixture.CreateMessage(33, "billing.events", [0x05], [0x15], createdAt));

        // сообщения битого кадра в канал не попали; транзакция только из битого кадра — маркер позиции
        var messages = await ReadMessagesAsync(channel, 4, cts.Token);
        messages.Select(message => message.Id).ShouldBe([31L, 32L, 0L, 33L]);
        messages[2].IsPositionMarker.ShouldBeTrue();
        messages[2].IsHeartbeat.ShouldBeFalse();
        messages[2].TransactionEndLsn.ShouldNotBeNull().ShouldBeGreaterThan(0UL);
        messages[1].TransactionEndLsn.ShouldNotBeNull();
        messages[^1].TransactionEndLsn.ShouldNotBeNull();

        reading.IsCompleted.ShouldBeFalse();
        await cts.CancelAsync();
        await Wait.SwallowAsync(reading);

        malformedLogger.Entries.Count(entry => entry.Level == LogLevel.Error).ShouldBe(2);
        malformedLogger.Entries.ShouldAllBe(entry => entry.Message.Contains("Frame"));
        logger.Entries.ShouldNotContain(entry => entry.Level == LogLevel.Warning);
        var text = await MetricsExport.ExportAsync(registry);
        MetricsExport.ReadValue(text, "outbox_skipped_messages_total", slotName, "frame").ShouldBe(2);
        MetricsExport.ReadValue(text, "outbox_processor_read_messages_current", slotName).ShouldBe(3);
    }

    [Fact]
    public async Task Read_Heartbeat_ComesAsFlaggedMessageWithCommitLsn()
    {
        var publicationName = IntegrationFixture.NewName();
        await fixture.CreateEmptyPublicationAsync(publicationName);
        var slotName = IntegrationFixture.NewName();
        await fixture.CreateLogicalSlotAsync(slotName);
        var confirmedBefore = (await fixture.GetSlotsAsync(slotName)).Single().ConfirmedFlushLsn;

        var (_, logger, _, channel, cts, reading) = StartReader(publicationName, slotName);
        using var __ = cts;

        await fixture.ExecuteAsync(
            "SELECT pg_logical_emit_message(true, $1, 'heartbeat')",
            OutboxHeartbeatEmitter.Prefix(Prefix, slotName));

        var heartbeat = (await ReadMessagesAsync(channel, 1, cts.Token)).ShouldHaveSingleItem();
        heartbeat.IsHeartbeat.ShouldBeTrue();
        heartbeat.TransactionEndLsn.ShouldNotBeNull().ShouldBeGreaterThan(0UL);

        await cts.CancelAsync();
        await Wait.SwallowAsync(reading);

        var confirmedAfter = (await fixture.GetSlotsAsync(slotName)).Single().ConfirmedFlushLsn;
        confirmedAfter.ShouldBe(confirmedBefore);

        logger.Entries.ShouldContain(entry => entry.Level == LogLevel.Debug && entry.Message.Contains("heartbeat"));
        logger.Entries.ShouldNotContain(entry => entry.Level == LogLevel.Warning);
    }

    private (OutboxSlotReader Reader, RecordingLogger<OutboxSlotReader> Logger, CollectorRegistry Registry, Channel<OutboxMessage> Channel, CancellationTokenSource Cts, Task Reading) StartReader(
        string publicationName,
        string slotName,
        RecordingLogger<MalformedMessageHandler>? malformedLogger = null)
    {
        var logger = new RecordingLogger<OutboxSlotReader>();
        var processorOptions = Options.Create(new ProcessorOptions { HeartbeatIntervalSeconds = 3600 });
        var storageOptions = fixture.BuildOptions<OutboxStorageOptions>(
            OutboxStorageOptions.ConfigurationSection,
            (OutboxStorageOptions.ConfigurationSection + ":WalMessagePrefix", $" {Prefix} "));
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName);
        var reader = new OutboxSlotReader(
            fixture.BuildOptions<PostgresOptions>(PostgresOptions.ConfigurationSection),
            fixture.BuildOptions<ReplicationOptions>(
                ReplicationOptions.ConfigurationSection,
                (ReplicationOptions.ConfigurationSection + ":SlotName", slotName),
                (ReplicationOptions.ConfigurationSection + ":PublicationName", publicationName)),
            storageOptions,
            processorOptions,
            fixture.CreateHeartbeat(
                slotName,
                storageOptions,
                processorOptions,
                fixture.BuildOptions<PostgresOptions>(PostgresOptions.ConfigurationSection)),
            new ReplicationProgress(),
            TimeProvider.System,
            metrics,
            fixture.CreateMalformedMessageHandler(metrics, malformedLogger),
            logger);

        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16) { SingleWriter = true });
        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var reading = reader.ReadAsync(channel.Writer, cts.Token);
        return (reader, logger, registry, channel, cts, reading);
    }

    private static async Task<List<OutboxMessage>> ReadMessagesAsync(
        Channel<OutboxMessage> channel,
        int expected,
        CancellationToken cancellationToken)
    {
        var messages = new List<OutboxMessage>();
        while (messages.Count < expected)
        {
            while (messages.Count < expected && channel.Reader.TryRead(out var message))
            {
                messages.Add(message);
            }

            if (messages.Count < expected)
            {
                await channel.Reader.WaitToReadAsync(cancellationToken);
            }
        }

        return messages;
    }
}
