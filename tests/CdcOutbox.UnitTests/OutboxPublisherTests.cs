using System.Text;
using System.Threading.Channels;
using CdcOutbox.Core;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Metrics;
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

public sealed class OutboxPublisherTests
{
    private const string SlotName = "outbox_unit_slot";
    private static readonly ClusterIdentity Identity = new(741852963L, 1);

    [Fact]
    public async Task Publish_SendsKeyBodyTopicAndCreateTimeTimestamp()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer();
        var createdAt = new DateTime(2026, 10, 23, 8, 0, 0, DateTimeKind.Utc);
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "k1", headers: "{}", createdAt: createdAt));
        await channel.Writer.WriteAsync(CreateMessage(id: 2, key: "k2", headers: "{}", createdAt: createdAt));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await CreatePublisher(producer, metrics).PublishAsync(channel.Reader, cts.Token);

        producer.Produced.Count.ShouldBe(2);
        var first = producer.Produced[0];
        first.Topic.ShouldBe("orders.events");
        first.Partition.ShouldBe(Partition.Any);
        first.Message.Key.ShouldBe(Encoding.UTF8.GetBytes("k1"));
        first.Message.Value.ShouldBe(Encoding.UTF8.GetBytes("body-k1"));
        first.Message.Timestamp.Type.ShouldBe(TimestampType.CreateTime);
        first.Message.Timestamp.UtcDateTime.ShouldBe(createdAt);
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_sent_messages_total{slot=\"it_slot\"} 2");
        text.ShouldContain("outbox_processor_pending_events_current{slot=\"it_slot\"} 0");
        text.ShouldContain("outbox_processor_publish_latency_seconds_count{slot=\"it_slot\"} 2");
        text.ShouldContain("outbox_message_age_seconds_count{slot=\"it_slot\"} 2");
    }

    [Fact]
    public async Task Publish_RoutesExplicitPartition()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "k", partition: 2));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await CreatePublisher(producer, metrics).PublishAsync(channel.Reader, cts.Token);

        producer.Produced.ShouldHaveSingleItem().Partition.ShouldBe(new Partition(2));
    }

    [Fact]
    public async Task Publish_MapsHeadersFromJson()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(
            CreateMessage(id: 1, key: "k", headers: "{\"trace-id\":\"abc\",\"source\":\"it\"}"));
        await channel.Writer.WriteAsync(CreateMessage(id: 2, key: "k", headers: "{}"));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await CreatePublisher(producer, metrics).PublishAsync(channel.Reader, cts.Token);

        var mapped = producer.Produced[0].Message.Headers.ShouldNotBeNull();
        mapped.Count.ShouldBe(2);
        Encoding.UTF8.GetString(mapped.GetLastBytes("trace-id")).ShouldBe("abc");
        Encoding.UTF8.GetString(mapped.GetLastBytes("source")).ShouldBe("it");
        producer.Produced[1].Message.Headers.ShouldNotBeNull().Count.ShouldBe(0);
    }

    [Theory]
    [InlineData("не json")]
    [InlineData("null")]
    [InlineData("{\"x\":null}")]
    [InlineData("[1,2]")]
    public async Task Publish_MalformedHeaders_SkipsMessageAndContinuesDelivery(string headers)
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer();
        var malformedLogger = new RecordingLogger<MalformedMessageHandler>();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "broken", headers: headers));
        await channel.Writer.WriteAsync(CreateMessage(id: 2, key: "valid", headers: "{}"));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await CreatePublisher(producer, metrics, malformedLogger: malformedLogger)
            .PublishAsync(channel.Reader, cts.Token);

        // пропущенное сообщение не отправлено и не попало в очередь повторов: цикл завершился
        ProducedKeys(producer).ShouldBe(["valid"]);
        var entry = malformedLogger.Entries.ShouldHaveSingleItem();
        entry.Level.ShouldBe(LogLevel.Error);
        entry.Message.ShouldContain("Headers");
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_sent_messages_total{slot=\"it_slot\"} 1");
        text.ShouldContain("outbox_skipped_messages_total{slot=\"it_slot\",reason=\"headers\"} 1");
        text.ShouldContain("outbox_processor_errors_total{slot=\"it_slot\"} 1");
        text.ShouldContain("outbox_processor_pending_events_current{slot=\"it_slot\"} 0");
    }

    [Fact]
    public async Task Publish_MalformedHeaders_InMiddleBatch_DoesNotStopWatermark()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer();
        var progress = new ReplicationProgress();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: 0x100));
        await channel.Writer.WriteAsync(CreateMessage(id: 2, key: "broken", headers: "не json"));
        await channel.Writer.WriteAsync(CreateMessage(id: 3, key: "3", transactionEndLsn: 0x300));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await CreatePublisher(producer, metrics, progress: progress)
            .PublishAsync(channel.Reader, cts.Token);

        // пропуск — не сбой доставки: позиции более поздних сообщений учитываются
        progress.DeliveredPosition.ShouldBe(0x300UL);
        ProducedKeys(producer).ShouldBe(["1", "3"]);
    }

    [Fact]
    public async Task Publish_MalformedHeaders_LastOfSourceTransaction_PositionMarkerCarriesItsLsn()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer();
        var progress = new ReplicationProgress();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1"));

        // последнее сообщение транзакции несло LSN её commit'а: пропуская его, LSN переносит маркер позиции
        await channel.Writer.WriteAsync(
            CreateMessage(id: 2, key: "broken", headers: "не json", transactionEndLsn: 0x200));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await CreatePublisher(producer, metrics, progress: progress)
            .PublishAsync(channel.Reader, cts.Token);

        progress.DeliveredPosition.ShouldBe(0x200UL);
        CheckpointStore.DecodeValue(
            producer.Produced.Single(entry => entry.Topic == "cdc-checkpoints").Message.Value,
            offset: 0).Lsn.ShouldBe(0x200UL);
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_sent_messages_total{slot=\"it_slot\"} 1");
        text.ShouldContain("outbox_skipped_messages_total{slot=\"it_slot\",reason=\"headers\"} 1");

        // маркер позиции — не heartbeat
        text.ShouldNotContain("outbox_heartbeats_total{");
    }

    [Fact]
    public async Task Publish_FailedDelivery_GoesToRetryAndRepublished()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var attemptsByMessage = new Dictionary<string, int>();
        var producer = new FakeProducer((message, _) =>
        {
            var key = Encoding.UTF8.GetString(message.Key);
            attemptsByMessage.TryGetValue(key, out var attempts);
            attemptsByMessage[key] = attempts + 1;
            return key == "2" && attempts == 0
                ? Task.FromException<DeliveryResult<byte[], byte[]>>(
                    new ProduceException<byte[], byte[]>(
                        new Error(ErrorCode.MsgSizeTooLarge),
                        new DeliveryResult<byte[], byte[]>()))
                : Task.FromResult(new DeliveryResult<byte[], byte[]> { Status = PersistenceStatus.Persisted });
        });
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1"));
        await channel.Writer.WriteAsync(CreateMessage(id: 2, key: "2"));
        await channel.Writer.WriteAsync(CreateMessage(id: 3, key: "3"));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await CreatePublisher(producer, metrics).PublishAsync(channel.Reader, cts.Token);

        producer.Produced
            .Select(produced => Encoding.UTF8.GetString(produced.Message.Key))
            .ToList()
            .ShouldBe(new List<string> { "1", "2", "3", "2" });
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_sent_messages_total{slot=\"it_slot\"} 3");
        text.ShouldContain("outbox_processor_pending_events_current{slot=\"it_slot\"} 0");
        text.ShouldContain("outbox_processor_errors_total{slot=\"it_slot\"} 1");
    }

    [Fact]
    public async Task Publish_ProduceThrowsSync_RetriesBatchWithoutLoss()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer((_, attempt) => attempt < 3
            ? throw new IOException("брокер недоступен")
            : Task.FromResult(new DeliveryResult<byte[], byte[]> { Status = PersistenceStatus.Persisted }));
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1"));
        await channel.Writer.WriteAsync(CreateMessage(id: 2, key: "2"));
        await channel.Writer.WriteAsync(CreateMessage(id: 3, key: "3"));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await CreatePublisher(producer, metrics).PublishAsync(channel.Reader, cts.Token);

        producer.Produced.Count.ShouldBe(6);
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_sent_messages_total{slot=\"it_slot\"} 3");
        text.ShouldContain("outbox_processor_errors_total{slot=\"it_slot\"} 3");
    }

    [Fact]
    public async Task Publish_CompletedEmptyChannel_Exits()
    {
        var metrics = new OutboxMetrics(new CollectorRegistry(), slotName: "it_slot");
        var producer = new FakeProducer();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var publishing = CreatePublisher(producer, metrics).PublishAsync(channel.Reader, cts.Token);
        await publishing.WaitAsync(TimeSpan.FromSeconds(10));

        publishing.IsCompletedSuccessfully.ShouldBeTrue();
    }

    [Fact]
    public async Task Publish_CancellationWhileIdle_CompletesWithoutError()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var publishing = CreatePublisher(producer, metrics).PublishAsync(channel.Reader, cts.Token);
        await Task.Delay(200);
        await cts.CancelAsync();
        await SwallowAsync(publishing);

        var text = await MetricsExport.ExportAsync(registry);
        text.Split('\n')
            .Where(line => line.StartsWith("outbox_processor_errors_total{", StringComparison.Ordinal))
            .ShouldNotContain(line => !line.EndsWith(" 0"));
    }

    [Fact]
    public async Task Publish_CompletedChannel_SavesFinalCheckpointWithWatermark()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: null));
        await channel.Writer.WriteAsync(CreateMessage(id: 2, key: "2", transactionEndLsn: 0x200));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await CreatePublisher(producer, metrics, checkpointIntervalSeconds: 3600)
            .PublishAsync(channel.Reader, cts.Token);

        var checkpoint = producer.Produced.Single(entry => entry.Topic == "cdc-checkpoints");
        checkpoint.Partition.ShouldBe(new Partition(0));
        Encoding.UTF8.GetString(checkpoint.Message.Key).ShouldBe(SlotName);
        CheckpointStore.DecodeValue(checkpoint.Message.Value, offset: 0)
            .ShouldBe(new CheckpointState(0x200UL, Identity.SystemIdentifier, Identity.Timeline));
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_checkpoint_age_seconds{slot=\"it_slot\"} 0");
    }

    [Fact]
    public async Task Publish_CheckpointCadence_SavesWhileChannelOpen()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: 0x100));
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var publishing = CreatePublisher(producer, metrics, checkpointIntervalSeconds: 1)
            .PublishAsync(channel.Reader, cts.Token);
        var saved = await TestWait.WaitForAsync(
            () => producer.Produced.Any(entry => entry.Topic == "cdc-checkpoints"),
            TimeSpan.FromSeconds(10));

        saved.ShouldBeTrue();
        channel.Writer.Complete();
        await publishing;
    }

    [Fact]
    public async Task Publish_FailedDelivery_CheckpointSavedAfterRetrySucceeds()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var attemptsByMessage = new Dictionary<string, int>();
        var producer = new FakeProducer((message, _) =>
        {
            var key = Encoding.UTF8.GetString(message.Key);
            attemptsByMessage.TryGetValue(key, out var attempts);
            attemptsByMessage[key] = attempts + 1;
            return key == "2" && attempts == 0
                ? Task.FromException<DeliveryResult<byte[], byte[]>>(
                    new ProduceException<byte[], byte[]>(
                        new Error(ErrorCode.MsgSizeTooLarge),
                        new DeliveryResult<byte[], byte[]>()))
                : Task.FromResult(new DeliveryResult<byte[], byte[]> { Status = PersistenceStatus.Persisted });
        });
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: null));
        await channel.Writer.WriteAsync(CreateMessage(id: 2, key: "2", transactionEndLsn: 0x200));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await CreatePublisher(producer, metrics, checkpointIntervalSeconds: 3600)
            .PublishAsync(channel.Reader, cts.Token);

        var checkpoint = producer.Produced.Single(entry => entry.Topic == "cdc-checkpoints");
        CheckpointStore.DecodeValue(checkpoint.Message.Value, offset: 0).Lsn.ShouldBe(0x200UL);
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_errors_total{slot=\"it_slot\"} 1");
    }

    [Theory]
    [InlineData(ErrorCode.Local_Fenced)]
    [InlineData(ErrorCode.ProducerFenced)]
    public async Task Publish_CommitFenced_ThrowsLeadershipLost(ErrorCode code)
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer { OnCommit = () => new KafkaException(new Error(code)) };
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: 0x100));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var publishing = CreatePublisher(producer, metrics).PublishAsync(channel.Reader, cts.Token);
        await TestAssert.AssertThrowsAsync<LeadershipLostException>(publishing);

        producer.TransactionCalls.ShouldContain("abort");
        // fencing — потеря лидерства, а не ошибка процессора: RegisterError
        // не вызывался — серии-значения errors_total в экспорте нет
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldNotContain("outbox_processor_errors_total{");
    }

    [Fact]
    public async Task Publish_FencedWhileIdle_ThrowsLeadershipLost()
    {
        // последовательность реального клиента: очередь простаивающего продюсера очищена,
        // код fencing приносит commit той же пачки
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer((_, _) => Task.FromException<DeliveryResult<byte[], byte[]>>(
            new ProduceException<byte[], byte[]>(new Error(ErrorCode.Local_PurgeQueue), new DeliveryResult<byte[], byte[]>())))
        {
            OnCommit = static () => new KafkaException(new Error(ErrorCode.Local_Fenced)),
        };
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: 0x100));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var publishing = CreatePublisher(producer, metrics).PublishAsync(channel.Reader, cts.Token);
        var exception = await TestAssert.AssertThrowsAsync<LeadershipLostException>(publishing);

        Fencing.IsFenced(exception.InnerException!).ShouldBeTrue();
        // цикл не повторился: одна попытка публикации
        producer.Produced.ShouldHaveSingleItem();
        producer.TransactionCalls.ShouldBe(["begin", "commit", "abort"]);
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_pending_events_current{slot=\"it_slot\"} 0");
    }

    [Theory]
    [InlineData(ErrorCode.Local_Fenced)]
    [InlineData(ErrorCode.ProducerFenced)]
    public async Task Publish_AbortFenced_ThrowsLeadershipLost(ErrorCode code)
    {
        // commit не прошёл по другой причине, а откат заблокирован fencing
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer
        {
            OnCommit = static () => new KafkaException(new Error(ErrorCode.Local_Inconsistent)),
            OnAbort = () => new KafkaException(new Error(code)),
        };
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: 0x100));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var publishing = CreatePublisher(producer, metrics).PublishAsync(channel.Reader, cts.Token);
        var exception = await TestAssert.AssertThrowsAsync<LeadershipLostException>(publishing);

        // причина fencing — откат: его ошибка внутри LeadershipLostException
        exception.InnerException.ShouldBeOfType<KafkaException>().Error.Code.ShouldBe(code);
        producer.TransactionCalls.ShouldContain("abort");
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_pending_events_current{slot=\"it_slot\"} 0");
    }

    [Theory]
    [InlineData(ErrorCode.Local_TimedOut)]
    [InlineData(ErrorCode.Local_Resolve)]
    public async Task Publish_FencedCommitWithFailedAbort_ThrowsLeadershipLost(ErrorCode abortCode)
    {
        // транзакция упала по fencing, откат — по другой причине: fencing транзакции важнее
        var producer = new FakeProducer
        {
            OnCommit = static () => new KafkaException(new Error(ErrorCode.Local_Fenced)),
            OnAbort = () => new KafkaException(new Error(abortCode)),
        };
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: 0x100));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var exception = await TestAssert.AssertThrowsAsync<LeadershipLostException>(
            CreatePublisher(producer, new OutboxMetrics(new CollectorRegistry(), slotName: "it_slot"))
                .PublishAsync(channel.Reader, cts.Token));

        // причина fencing — транзакция, а не неудачный откат
        exception.InnerException.ShouldBeOfType<KafkaException>().Error.Code.ShouldBe(ErrorCode.Local_Fenced);
        producer.TransactionCalls.ShouldBe(["begin", "commit", "abort"]);
    }

    [Theory]
    [InlineData(ErrorCode.Local_Fenced)]
    [InlineData(ErrorCode.ProducerFenced)]
    public async Task Publish_BeginFenced_ThrowsLeadershipLostWithoutAbort(ErrorCode code)
    {
        var producer = new FakeProducer { OnBegin = () => new KafkaException(new Error(code)) };
        var metrics = new OutboxMetrics(new CollectorRegistry(), slotName: "it_slot");
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: 0x100));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await TestAssert.AssertThrowsAsync<LeadershipLostException>(
            CreatePublisher(producer, metrics).PublishAsync(channel.Reader, cts.Token));

        producer.Produced.ShouldBeEmpty();
        producer.TransactionCalls.ShouldBeEmpty();
    }

    [Theory]
    [InlineData(ErrorCode.Local_Fenced)]
    [InlineData(ErrorCode.ProducerFenced)]
    public async Task Publish_IdleCheckpointCommitFenced_ThrowsLeadershipLost(ErrorCode code)
    {
        var registry = new CollectorRegistry();
        var producer = new FakeProducer { OnCommit = () => new KafkaException(new Error(code)) };
        var progress = new ReplicationProgress();
        progress.SetIdentity(Identity);
        progress.MarkDelivered(0x100);
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await TestAssert.AssertThrowsAsync<LeadershipLostException>(
            CreatePublisher(producer, new OutboxMetrics(registry, slotName: "it_slot"), progress: progress)
                .PublishAsync(channel.Reader, cts.Token));

        // финальный checkpoint на заблокированном продюсере не пытается сохраниться: попытки и ложной ошибки нет
        producer.TransactionCalls.ShouldBe(["begin", "commit", "abort"]);
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldNotContain("outbox_checkpoint_errors_total{");
    }

    [Fact]
    public async Task Publish_IdleCheckpointFencedAbort_ThrowsLeadershipLost()
    {
        // fencing виден только в откате: сбой доставки очистил очередь, commit не достигнут
        var producer = new FakeProducer((_, _) => Task.FromException<DeliveryResult<byte[], byte[]>>(
            new ProduceException<byte[], byte[]>(new Error(ErrorCode.Local_PurgeQueue), new DeliveryResult<byte[], byte[]>())))
        {
            OnAbort = static () => new KafkaException(new Error(ErrorCode.Local_Fenced)),
        };
        var progress = new ReplicationProgress();
        progress.SetIdentity(Identity);
        progress.MarkDelivered(0x100);
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var publishing = CreatePublisher(producer, new OutboxMetrics(new CollectorRegistry(), slotName: "it_slot"), progress: progress)
            .PublishAsync(channel.Reader, cts.Token);
        var exception = await TestAssert.AssertThrowsAsync<LeadershipLostException>(publishing);

        Fencing.IsFenced(exception.InnerException!).ShouldBeTrue();
        producer.TransactionCalls.ShouldContain("abort");
    }

    [Theory]
    [InlineData(ErrorCode.Local_Conflict)]
    [InlineData(ErrorCode.Local_State)]
    public async Task Publish_BeginFailsWithoutFencing_RequiresProducerRecovery(ErrorCode code)
    {
        // коды реального клиента при незавершённом откате: «Conflicting abort_transaction API call
        // is already in progress», затем «Operation not valid in state BeginAbort»
        var registry = new CollectorRegistry();
        var producer = new FakeProducer { OnBegin = () => new KafkaException(new Error(code)) };
        var progress = new ReplicationProgress();
        progress.SetIdentity(Identity);
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: 0x100));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var exception = await TestAssert.AssertThrowsAsync<ProducerRecoveryRequiredException>(
            CreatePublisher(producer, new OutboxMetrics(registry, slotName: "it_slot"), progress: progress)
                .PublishAsync(channel.Reader, cts.Token));

        Fencing.IsFenced(exception.InnerException!).ShouldBeFalse();
        producer.Produced.ShouldBeEmpty();
        producer.TransactionCalls.ShouldBeEmpty();
        progress.DeliveredPosition.ShouldBe(0UL);
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_errors_total{slot=\"it_slot\"} 1");
    }

    [Fact]
    public async Task Publish_BeginFailsWithoutFencingOnSecondBatch_IsNotSilentlyDropped()
    {
        var begins = 0;
        var producer = new FakeProducer
        {
            OnBegin = () => Interlocked.Increment(ref begins) == 2
                ? new KafkaException(new Error(ErrorCode.Local_State))
                : null,
        };
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1"));
        await channel.Writer.WriteAsync(CreateMessage(id: 2, key: "2"));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        // прежде исключение begin глоталось общим catch: публикация завершалась штатно,
        // а второе сообщение молча терялось
        await TestAssert.AssertThrowsAsync<ProducerRecoveryRequiredException>(
            CreatePublisher(producer, new OutboxMetrics(new CollectorRegistry(), slotName: "it_slot"), batchSize: 1)
                .PublishAsync(channel.Reader, cts.Token));

        ProducedKeys(producer).ShouldBe(["1"]);
    }

    [Theory]
    [InlineData(ErrorCode.Local_TimedOut)]
    [InlineData(ErrorCode.Local_Resolve)]
    // координатор доступен, но транзакция на брокере уже завершена: фатальный ответ на откат
    [InlineData(ErrorCode.InvalidTxnState)]
    public async Task Publish_AbortFailsWithoutFencing_RequiresProducerRecovery(ErrorCode abortCode)
    {
        // последовательность реального клиента при недоступном координаторе: commit требует отката,
        // откат не завершается («Timed out waiting for operation to finish, retry call to resume»)
        var registry = new CollectorRegistry();
        var commits = 0;
        var producer = new FakeProducer
        {
            OnCommit = () => Interlocked.Increment(ref commits) == 3
                ? new KafkaTxnRequiresAbortException(new Error(ErrorCode.Local_TimedOut))
                : null,
            OnAbort = () => new KafkaException(new Error(abortCode)),
        };
        var progress = new ReplicationProgress();
        progress.SetIdentity(Identity);
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: 0x100));
        await channel.Writer.WriteAsync(CreateMessage(id: 2, key: "2", transactionEndLsn: 0x200));
        await channel.Writer.WriteAsync(CreateMessage(id: 3, key: "3", transactionEndLsn: 0x300));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var exception = await Should.ThrowAsync<ProducerRecoveryRequiredException>(
            () => CreatePublisher(producer, new OutboxMetrics(registry, slotName: "it_slot"), batchSize: 1, progress: progress)
                .PublishAsync(channel.Reader, cts.Token));

        exception.InnerException.ShouldBeOfType<KafkaException>().Error.Code.ShouldBe(abortCode);
        exception.TransactionError.ShouldBeOfType<KafkaTxnRequiresAbortException>();
        // на непригодном продюсере цикл не повторяется и финальный checkpoint не сохраняется
        producer.TransactionCalls.ShouldBe(["begin", "commit", "begin", "commit", "begin", "commit", "abort"]);
        progress.DeliveredPosition.ShouldBe(0x200UL);
        progress.CheckpointedPosition.ShouldBe(0x100UL);
        var text = await MetricsExport.ExportAsync(registry);
        // третье сообщение получило delivery-репорт, но не зафиксировано: водяной знак его не учитывает
        text.ShouldContain("outbox_processor_sent_messages_total{slot=\"it_slot\"} 3");
        text.ShouldContain("outbox_processor_pending_events_current{slot=\"it_slot\"} 0");
        text.ShouldNotContain("outbox_checkpoint_errors_total{");
    }

    [Fact]
    public async Task Publish_IdleCheckpointAbortFailsWithoutFencing_RequiresProducerRecovery()
    {
        var producer = new FakeProducer((_, _) => Task.FromException<DeliveryResult<byte[], byte[]>>(
            new ProduceException<byte[], byte[]>(new Error(ErrorCode.Local_PurgeQueue), new DeliveryResult<byte[], byte[]>())))
        {
            OnAbort = static () => new KafkaRetriableException(new Error(ErrorCode.Local_TimedOut)),
        };
        var registry = new CollectorRegistry();
        var progress = new ReplicationProgress();
        progress.SetIdentity(Identity);
        progress.MarkDelivered(0x100);
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var exception = await Should.ThrowAsync<ProducerRecoveryRequiredException>(
            () => CreatePublisher(producer, new OutboxMetrics(registry, slotName: "it_slot"), progress: progress)
                .PublishAsync(channel.Reader, cts.Token));

        exception.TransactionError.ShouldBeOfType<ProduceException<byte[], byte[]>>();
        // повтор по кадансу на непригодном продюсере не выполняется, неудачное сохранение учтено
        producer.TransactionCalls.ShouldBe(["begin", "abort"]);
        progress.CheckpointedPosition.ShouldBe(0UL);
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_checkpoint_errors_total{slot=\"it_slot\"} 1");
    }

    [Theory]
    [InlineData(ErrorCode.Local_Conflict)]
    [InlineData(ErrorCode.Local_State)]
    public async Task Publish_IdleCheckpointBeginFailsWithoutFencing_RequiresProducerRecovery(ErrorCode code)
    {
        var producer = new FakeProducer { OnBegin = () => new KafkaException(new Error(code)) };
        var registry = new CollectorRegistry();
        var progress = new ReplicationProgress();
        progress.SetIdentity(Identity);
        progress.MarkDelivered(0x100);
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var exception = await TestAssert.AssertThrowsAsync<ProducerRecoveryRequiredException>(
            CreatePublisher(producer, new OutboxMetrics(registry, slotName: "it_slot"), progress: progress)
                .PublishAsync(channel.Reader, cts.Token));

        Fencing.IsFenced(exception.InnerException!).ShouldBeFalse();
        producer.TransactionCalls.ShouldBeEmpty();
        progress.CheckpointedPosition.ShouldBe(0UL);
        // неудачное сохранение учтено метрикой ошибок checkpoint
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_checkpoint_errors_total{slot=\"it_slot\"} 1");
    }

    [Fact]
    public async Task Publish_IdleCheckpointFailsOnceWithSuccessfulAbort_RetriesByCadence()
    {
        var registry = new CollectorRegistry();
        var commits = 0;
        var producer = new FakeProducer
        {
            OnCommit = () => Interlocked.Increment(ref commits) == 1
                ? new IOException("координатор транзакций недоступен")
                : null,
        };
        var progress = new ReplicationProgress();
        progress.SetIdentity(Identity);
        progress.MarkDelivered(0x100);
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var publishing = CreatePublisher(
                producer,
                new OutboxMetrics(registry, slotName: "it_slot"),
                retryDelaySeconds: 1,
                progress: progress)
            .PublishAsync(channel.Reader, cts.Token);
        var saved = await TestWait.WaitForAsync(() => progress.CheckpointedPosition == 0x100, TimeSpan.FromSeconds(10));
        saved.ShouldBeTrue();
        await cts.CancelAsync();
        await publishing;

        // успешный откат — не непригодность: сбой учтён и повторён по каденсу
        producer.TransactionCalls.ShouldBe(["begin", "commit", "abort", "begin", "commit"]);
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_checkpoint_errors_total{slot=\"it_slot\"} 1");
    }

    [Fact]
    public async Task Publish_CommitFailsOnce_RetriesWholeBatch()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var commits = 0;
        var producer = new FakeProducer
        {
            OnCommit = () => Interlocked.Increment(ref commits) == 1
                ? new IOException("координатор транзакций недоступен")
                : null,
        };
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1"));
        await channel.Writer.WriteAsync(CreateMessage(id: 2, key: "2", transactionEndLsn: 0x100));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await CreatePublisher(producer, metrics, retryDelaySeconds: 1, checkpointIntervalSeconds: 3600)
            .PublishAsync(channel.Reader, cts.Token);

        // первый commit не прошёл — весь батч повторён заново (записи прерванной
        // транзакции невидимы read_committed-читателям), второй зафиксировал события и checkpoint
        producer.Produced.Count(entry => entry.Topic == "orders.events").ShouldBe(4);
        var checkpoints = producer.Produced.Where(entry => entry.Topic == "cdc-checkpoints").ToList();
        checkpoints.Count.ShouldBe(2);
        CheckpointStore.DecodeValue(checkpoints[^1].Message.Value, offset: 0).Lsn.ShouldBe(0x100UL);
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_processor_errors_total{slot=\"it_slot\"} 1");
        text.ShouldContain("outbox_processor_pending_events_current{slot=\"it_slot\"} 0");
    }

    [Fact]
    public async Task Publish_IdleCheckpoint_SavesUnsavedProgressWithoutNewEvents()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var publishing = CreatePublisher(producer, metrics, checkpointIntervalSeconds: 1)
            .PublishAsync(channel.Reader, cts.Token);

        // первая транзакция несёт checkpoint сразу (первое сохранение — с первым прогрессом)
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: 0x100));
        var firstSaved = await TestWait.WaitForAsync(
            () => producer.Produced.Count(entry => entry.Topic == "cdc-checkpoints") == 1,
            TimeSpan.FromSeconds(10));
        firstSaved.ShouldBeTrue();

        // вторая фиксируется без checkpoint (каденс не истёк), затем простой:
        // несохранённый прогресс уходит checkpoint-only транзакцией по каденцу
        await channel.Writer.WriteAsync(CreateMessage(id: 2, key: "2", transactionEndLsn: 0x200));
        var idleSaved = await TestWait.WaitForAsync(
            () => producer.Produced
                .Where(entry => entry.Topic == "cdc-checkpoints")
                .Any(entry => CheckpointStore.DecodeValue(entry.Message.Value, offset: 0).Lsn == 0x200UL),
            TimeSpan.FromSeconds(10));
        idleSaved.ShouldBeTrue();

        channel.Writer.Complete();
        await publishing;
        producer.Produced.Count(entry => entry.Topic == "cdc-checkpoints").ShouldBe(2);
    }

    [Fact]
    public async Task Publish_Heartbeat_CheckpointDue_SavesCheckpointWithoutProducingEvents()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateHeartbeat(transactionEndLsn: 0x100));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await CreatePublisher(producer, metrics, checkpointIntervalSeconds: 3600)
            .PublishAsync(channel.Reader, cts.Token);

        producer.Produced.ShouldHaveSingleItem().Topic.ShouldBe("cdc-checkpoints");
        CheckpointStore.DecodeValue(producer.Produced[0].Message.Value, offset: 0).Lsn.ShouldBe(0x100UL);
        producer.TransactionCalls.ShouldContain("commit");
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_heartbeats_total{slot=\"it_slot\"} 1");
        text.ShouldNotContain("outbox_processor_sent_messages_total{");
    }

    [Fact]
    public async Task Publish_Heartbeat_CheckpointNotDue_NoKafkaTransactionAndCheckpointByCadence()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var publishing = CreatePublisher(producer, metrics, checkpointIntervalSeconds: 1)
            .PublishAsync(channel.Reader, cts.Token);

        // первая транзакция несёт checkpoint сразу
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: 0x100));
        var firstSaved = await TestWait.WaitForAsync(
            () => producer.Produced.Any(entry => entry.Topic == "cdc-checkpoints"),
            TimeSpan.FromSeconds(10));
        firstSaved.ShouldBeTrue();
        var beginsAfterEvent = producer.TransactionCalls.Count(call => call == "begin");

        // heartbeat в пределах каденса: без транзакции Kafka
        await channel.Writer.WriteAsync(CreateHeartbeat(transactionEndLsn: 0x200));
        await Task.Delay(300);
        producer.TransactionCalls.Count(call => call == "begin").ShouldBe(beginsAfterEvent);

        // позиция heartbeat уходит checkpoint-only транзакцией по каденсу
        var idleSaved = await TestWait.WaitForAsync(
            () => producer.Produced
                .Where(entry => entry.Topic == "cdc-checkpoints")
                .Any(entry => CheckpointStore.DecodeValue(entry.Message.Value, offset: 0).Lsn == 0x200UL),
            TimeSpan.FromSeconds(10));
        idleSaved.ShouldBeTrue();

        channel.Writer.Complete();
        await publishing;

        // всего две транзакции: батч события и checkpoint-only — на heartbeat ни одной
        producer.TransactionCalls.Count(call => call == "begin").ShouldBe(2);
        producer.Produced.Count(entry => entry.Topic == "orders.events").ShouldBe(1);
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_heartbeats_total{slot=\"it_slot\"} 1");
    }

    [Fact]
    public async Task Publish_EventAndHeartbeat_CheckpointCoversHeartbeatPosition()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1"));
        await channel.Writer.WriteAsync(CreateHeartbeat(transactionEndLsn: 0x200));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await CreatePublisher(producer, metrics, checkpointIntervalSeconds: 3600)
            .PublishAsync(channel.Reader, cts.Token);

        producer.Produced.Count(entry => entry.Topic == "orders.events").ShouldBe(1);
        var checkpoint = producer.Produced.Single(entry => entry.Topic == "cdc-checkpoints");
        CheckpointStore.DecodeValue(checkpoint.Message.Value, offset: 0).Lsn.ShouldBe(0x200UL);
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_heartbeats_total{slot=\"it_slot\"} 1");
        text.ShouldContain("outbox_processor_sent_messages_total{slot=\"it_slot\"} 1");
    }

    [Fact]
    public async Task Publish_HeartbeatBeforeFailedEvent_CheckpointAtHeartbeatPosition()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer(CreateFailsFirstAttempt("1"));
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));

        // heartbeat старше сбойного события — оба в одном батче
        await channel.Writer.WriteAsync(CreateHeartbeat(transactionEndLsn: 0x100));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1"));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await CreatePublisher(producer, metrics, checkpointIntervalSeconds: 3600)
            .PublishAsync(channel.Reader, cts.Token);

        producer.Produced.Count(entry => entry.Topic == "orders.events").ShouldBe(2);
        var checkpoint = producer.Produced.Single(entry => entry.Topic == "cdc-checkpoints");
        CheckpointStore.DecodeValue(checkpoint.Message.Value, offset: 0).Lsn.ShouldBe(0x100UL);
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_heartbeats_total{slot=\"it_slot\"} 1");
    }

    [Fact]
    public async Task Publish_HeartbeatAfterFailedEvent_DoesNotAdvanceCheckpoint()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer(CreateFailsFirstAttempt("1"));
        var progress = new ReplicationProgress();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));

        // сбойное событие старше heartbeat — оба в одном батче
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1"));
        await channel.Writer.WriteAsync(CreateHeartbeat(transactionEndLsn: 0x200));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await CreatePublisher(producer, metrics, checkpointIntervalSeconds: 3600, progress: progress)
            .PublishAsync(channel.Reader, cts.Token);

        // heartbeat не учтён: за его позицией стояло недоставленное событие
        progress.DeliveredPosition.ShouldBe(0UL);
        producer.Produced.ShouldNotContain(entry => entry.Topic == "cdc-checkpoints");
        producer.Produced.Count(entry => entry.Topic == "orders.events").ShouldBe(2);
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldNotContain("outbox_heartbeats_total{");
    }

    [Fact]
    public async Task Publish_PositionMarker_CheckpointDue_SavesCheckpointWithoutProducingEvents()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreatePositionMarker(transactionEndLsn: 0x100));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await CreatePublisher(producer, metrics, checkpointIntervalSeconds: 3600)
            .PublishAsync(channel.Reader, cts.Token);

        producer.Produced.ShouldHaveSingleItem().Topic.ShouldBe("cdc-checkpoints");
        CheckpointStore.DecodeValue(producer.Produced[0].Message.Value, offset: 0).Lsn.ShouldBe(0x100UL);
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldNotContain("outbox_heartbeats_total{");
        text.ShouldNotContain("outbox_processor_sent_messages_total{");
    }

    [Fact]
    public async Task Publish_PositionMarker_CheckpointNotDue_NoKafkaTransactionAndCheckpointByCadence()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var publishing = CreatePublisher(producer, metrics, checkpointIntervalSeconds: 1)
            .PublishAsync(channel.Reader, cts.Token);

        // первая транзакция несёт checkpoint сразу
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: 0x100));
        var firstSaved = await TestWait.WaitForAsync(
            () => producer.Produced.Any(entry => entry.Topic == "cdc-checkpoints"),
            TimeSpan.FromSeconds(10));
        firstSaved.ShouldBeTrue();
        var beginsAfterEvent = producer.TransactionCalls.Count(call => call == "begin");

        // маркер в пределах каденса: без транзакции Kafka
        await channel.Writer.WriteAsync(CreatePositionMarker(transactionEndLsn: 0x200));
        await Task.Delay(300);
        producer.TransactionCalls.Count(call => call == "begin").ShouldBe(beginsAfterEvent);

        // позиция маркера уходит checkpoint-only транзакцией по каденсу
        var idleSaved = await TestWait.WaitForAsync(
            () => producer.Produced
                .Where(entry => entry.Topic == "cdc-checkpoints")
                .Any(entry => CheckpointStore.DecodeValue(entry.Message.Value, offset: 0).Lsn == 0x200UL),
            TimeSpan.FromSeconds(10));
        idleSaved.ShouldBeTrue();

        channel.Writer.Complete();
        await publishing;

        producer.TransactionCalls.Count(call => call == "begin").ShouldBe(2);
        producer.Produced.Count(entry => entry.Topic == "orders.events").ShouldBe(1);
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldNotContain("outbox_heartbeats_total{");
    }

    [Fact]
    public async Task Publish_PositionMarkerAfterFailedEvent_DoesNotAdvanceCheckpoint()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer(CreateFailsAlways("1"));
        var progress = new ReplicationProgress();
        var logger = new RecordingLogger<OutboxPublisher>();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: 0x100));
        await channel.Writer.WriteAsync(CreatePositionMarker(transactionEndLsn: 0x200));
        channel.Writer.Complete();

        // за позицией маркера стоит недоставленное событие — правило доставленного префикса
        await StopAfterFirstDeliveryFailureAsync(
            CreatePublisher(producer, metrics, logger: logger, progress: progress),
            channel.Reader,
            logger);

        progress.DeliveredPosition.ShouldBe(0UL);
        producer.Produced.ShouldNotContain(entry => entry.Topic == "cdc-checkpoints");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Publish_FailureInMiddleBatch_WatermarkStopsAtDeliveredPrefix(bool channelCompleted)
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer(CreateFailsAlways("2"));
        var progress = new ReplicationProgress();
        var logger = new RecordingLogger<OutboxPublisher>();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: 0x100));
        await channel.Writer.WriteAsync(CreateMessage(id: 2, key: "2", transactionEndLsn: 0x200));
        await channel.Writer.WriteAsync(CreateMessage(id: 3, key: "3", transactionEndLsn: 0x300));
        if (channelCompleted)
        {
            channel.Writer.Complete();
        }

        await StopAfterFirstDeliveryFailureAsync(
            CreatePublisher(producer, metrics, logger: logger, progress: progress),
            channel.Reader,
            logger);

        progress.DeliveredPosition.ShouldBe(0x100UL);
        var checkpoint = producer.Produced.Single(entry => entry.Topic == "cdc-checkpoints");
        CheckpointStore.DecodeValue(checkpoint.Message.Value, offset: 0).Lsn.ShouldBe(0x100UL);
        producer.TransactionCalls.ShouldContain("commit");
        ProducedKeys(producer).Count(key => key == "1").ShouldBe(1);
        ProducedKeys(producer).Count(key => key == "3").ShouldBe(1);
    }

    [Fact]
    public async Task Publish_FailureFirstInBatch_DoesNotMoveWatermark()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer(CreateFailsAlways("1"));
        var progress = new ReplicationProgress();
        var logger = new RecordingLogger<OutboxPublisher>();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: 0x100));
        await channel.Writer.WriteAsync(CreateMessage(id: 2, key: "2", transactionEndLsn: 0x200));
        await channel.Writer.WriteAsync(CreateMessage(id: 3, key: "3", transactionEndLsn: 0x300));
        channel.Writer.Complete();

        await StopAfterFirstDeliveryFailureAsync(
            CreatePublisher(producer, metrics, logger: logger, progress: progress),
            channel.Reader,
            logger);

        progress.DeliveredPosition.ShouldBe(0UL);
        producer.Produced.ShouldNotContain(entry => entry.Topic == "cdc-checkpoints");
        producer.TransactionCalls.ShouldContain("commit");
        ProducedKeys(producer).Count(key => key == "2").ShouldBe(1);
        ProducedKeys(producer).Count(key => key == "3").ShouldBe(1);
    }

    [Fact]
    public async Task Publish_FailureLastInBatch_CheckpointAtLastDeliveredTransaction()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer(CreateFailsAlways("3"));
        var progress = new ReplicationProgress();
        var logger = new RecordingLogger<OutboxPublisher>();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: 0x100));
        await channel.Writer.WriteAsync(CreateMessage(id: 2, key: "2", transactionEndLsn: 0x200));
        await channel.Writer.WriteAsync(CreateMessage(id: 3, key: "3", transactionEndLsn: 0x300));
        channel.Writer.Complete();

        await StopAfterFirstDeliveryFailureAsync(
            CreatePublisher(producer, metrics, logger: logger, progress: progress),
            channel.Reader,
            logger);

        progress.DeliveredPosition.ShouldBe(0x200UL);
        var checkpoint = producer.Produced.Single(entry => entry.Topic == "cdc-checkpoints");
        CheckpointStore.DecodeValue(checkpoint.Message.Value, offset: 0).Lsn.ShouldBe(0x200UL);
        ProducedKeys(producer).Count(key => key == "1").ShouldBe(1);
        ProducedKeys(producer).Count(key => key == "2").ShouldBe(1);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Publish_FailureInsideSourceTransaction_PositionWaitsForFollowingMessageOrHeartbeat(bool followerIsHeartbeat)
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var progress = new ReplicationProgress();
        var commits = 0;
        var positionAfterRetry = ulong.MaxValue;
        var producer = new FakeProducer(CreateFailsFirstAttempt("2"))
        {
            OnCommit = () =>
            {
                if (Interlocked.Increment(ref commits) == 2)
                {
                    positionAfterRetry = progress.DeliveredPosition;
                }

                return null;
            },
        };
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1"));
        await channel.Writer.WriteAsync(CreateMessage(id: 2, key: "2"));
        await channel.Writer.WriteAsync(CreateMessage(id: 3, key: "3", transactionEndLsn: 0x100));
        await channel.Writer.WriteAsync(CreateMessage(id: 4, key: "4", transactionEndLsn: 0x200));
        await channel.Writer.WriteAsync(followerIsHeartbeat
            ? CreateHeartbeat(transactionEndLsn: 0x300)
            : CreateMessage(id: 5, key: "5", transactionEndLsn: 0x300));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await CreatePublisher(producer, metrics, batchSize: 4, progress: progress)
            .PublishAsync(channel.Reader, cts.Token);

        positionAfterRetry.ShouldBe(0UL);
        progress.DeliveredPosition.ShouldBe(0x300UL);
        var checkpoint = producer.Produced.Single(entry => entry.Topic == "cdc-checkpoints");
        CheckpointStore.DecodeValue(checkpoint.Message.Value, offset: 0).Lsn.ShouldBe(0x300UL);
    }

    [Fact]
    public async Task Publish_FailureInMiddleBatch_AfterRetrySucceedsPositionPassesRetriedMessage()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer(CreateFailsFirstAttempt("2"));
        var progress = new ReplicationProgress();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: 0x100));
        await channel.Writer.WriteAsync(CreateMessage(id: 2, key: "2", transactionEndLsn: 0x200));
        await channel.Writer.WriteAsync(CreateMessage(id: 3, key: "3", transactionEndLsn: 0x300));
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var publishing = CreatePublisher(producer, metrics, progress: progress)
            .PublishAsync(channel.Reader, cts.Token);
        var retried = await TestWait.WaitForAsync(
            () => progress.DeliveredPosition >= 0x200UL,
            TimeSpan.FromSeconds(10));

        retried.ShouldBeTrue();
        progress.DeliveredPosition.ShouldBe(0x200UL);

        await channel.Writer.WriteAsync(CreateHeartbeat(transactionEndLsn: 0x400));
        channel.Writer.Complete();
        await publishing;

        progress.DeliveredPosition.ShouldBe(0x400UL);
        var checkpoints = producer.Produced
            .Where(entry => entry.Topic == "cdc-checkpoints")
            .Select(entry => CheckpointStore.DecodeValue(entry.Message.Value, offset: 0).Lsn)
            .ToList();
        checkpoints.ShouldBe(new List<ulong> { 0x200UL, 0x400UL });
    }

    [Fact]
    public async Task Publish_FinalCheckpointWithoutClusterIdentity_IsNotSavedAndCountsError()
    {
        var registry = new CollectorRegistry();
        var metrics = new OutboxMetrics(registry, slotName: "it_slot");
        var producer = new FakeProducer(CreateFailsAlways("2"));
        var logger = new RecordingLogger<OutboxPublisher>();
        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(CreateMessage(id: 1, key: "1", transactionEndLsn: 0x100));
        await channel.Writer.WriteAsync(CreateMessage(id: 2, key: "2", transactionEndLsn: 0x200));
        channel.Writer.Complete();

        // идентичность кластера срока не установлена: доставленный префикс не может быть сохранён без неё
        await StopAfterFirstDeliveryFailureAsync(
            CreatePublisher(producer, metrics, logger: logger, establishIdentity: false),
            channel.Reader,
            logger);

        producer.Produced.ShouldNotContain(entry => entry.Topic == "cdc-checkpoints");
        var text = await MetricsExport.ExportAsync(registry);
        text.ShouldContain("outbox_checkpoint_errors_total{slot=\"it_slot\"} 1");
    }

    private static Func<Message<byte[], byte[]>, int, Task<DeliveryResult<byte[], byte[]>>> CreateFailsFirstAttempt(string key)
    {
        var attempts = 0;
        return (message, _) =>
            Encoding.UTF8.GetString(message.Key) == key && attempts++ == 0
                ? Task.FromException<DeliveryResult<byte[], byte[]>>(
                    new ProduceException<byte[], byte[]>(
                        new Error(ErrorCode.MsgSizeTooLarge),
                        new DeliveryResult<byte[], byte[]>()))
                : Task.FromResult(new DeliveryResult<byte[], byte[]>() { Status = PersistenceStatus.Persisted });
    }

    private static Func<Message<byte[], byte[]>, int, Task<DeliveryResult<byte[], byte[]>>> CreateFailsAlways(string key) =>
        (message, _) => Encoding.UTF8.GetString(message.Key) == key
            ? Task.FromException<DeliveryResult<byte[], byte[]>>(
                new ProduceException<byte[], byte[]>(
                    new Error(ErrorCode.MsgSizeTooLarge),
                    new DeliveryResult<byte[], byte[]>()))
            : Task.FromResult(new DeliveryResult<byte[], byte[]>() { Status = PersistenceStatus.Persisted });

    private static List<string> ProducedKeys(FakeProducer producer) =>
        producer.Produced
            .Where(entry => entry.Topic == "orders.events")
            .Select(entry => Encoding.UTF8.GetString(entry.Message.Key))
            .ToList();

    private static async Task StopAfterFirstDeliveryFailureAsync(
        OutboxPublisher publisher,
        ChannelReader<OutboxMessage> input,
        RecordingLogger<OutboxPublisher> logger)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var publishing = publisher.PublishAsync(input, cts.Token);
        var failed = await TestWait.WaitForAsync(
            () => logger.Entries.Any(entry => entry.Level == LogLevel.Error && entry.Message.Contains("Подтверждение доставки")),
            TimeSpan.FromSeconds(10));

        failed.ShouldBeTrue();
        await cts.CancelAsync();
        await SwallowAsync(publishing);
    }

    private static OutboxPublisher CreatePublisher(
        FakeProducer producer,
        OutboxMetrics metrics,
        int batchSize = 500,
        int retryDelaySeconds = 1,
        int checkpointIntervalSeconds = 3600,
        ILogger<OutboxPublisher>? logger = null,
        ReplicationProgress? progress = null,
        bool establishIdentity = true,
        ILogger<MalformedMessageHandler>? malformedLogger = null)
    {
        var effectiveProgress = progress ?? new ReplicationProgress();

        // идентичность кластера срока — как после стартовых проверок
        if (establishIdentity)
        {
            effectiveProgress.SetIdentity(Identity);
        }

        return new OutboxPublisher(
            producer,
            Options.Create(new ProcessorOptions
            {
                BatchSize = batchSize,
                RetryDelaySeconds = retryDelaySeconds,
                CheckpointIntervalSeconds = checkpointIntervalSeconds,
            }),
            TimeProvider.System,
            metrics,
            effectiveProgress,
            CreateCheckpointStore(producer),
            new MalformedMessageHandler(metrics, malformedLogger ?? NullLogger<MalformedMessageHandler>.Instance),
            logger ?? NullLogger<OutboxPublisher>.Instance);
    }

    private static CheckpointStore CreateCheckpointStore(FakeProducer producer) =>
        new(
            producer,
            Options.Create(new KafkaOptions()),
            Options.Create(new ReplicationOptions { SlotName = SlotName }),
            TimeProvider.System,
            NullLogger<CheckpointStore>.Instance);

    private static OutboxMessage CreateMessage(
        long id,
        string key,
        string headers = "{}",
        int? partition = null,
        DateTime? createdAt = null,
        ulong? transactionEndLsn = null) =>
        new()
        {
            Id = id,
            Topic = "orders.events",
            Key = Encoding.UTF8.GetBytes(key),
            Body = Encoding.UTF8.GetBytes($"body-{key}"),
            Headers = headers,
            Partition = partition,
            CreatedAt = createdAt ?? DateTime.UtcNow,
            TransactionEndLsn = transactionEndLsn,
        };

    private static OutboxMessage CreateHeartbeat(ulong transactionEndLsn)
    {
        var message = OutboxHeartbeatEmitter.CreateMessage();
        message.TransactionEndLsn = transactionEndLsn;
        return message;
    }

    private static OutboxMessage CreatePositionMarker(ulong transactionEndLsn)
    {
        var message = OutboxMessage.CreatePositionMarker();
        message.TransactionEndLsn = transactionEndLsn;
        return message;
    }

    private static async Task SwallowAsync(Task task)
    {
        try
        {
            await task;
        }
        catch (Exception)
        {
        }
    }
}
