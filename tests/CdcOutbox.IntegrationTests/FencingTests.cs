using System.Threading.Channels;
using CdcOutbox.Core;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Processing;
using CdcOutbox.Core.Redundancy;
using Confluent.Kafka;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Prometheus;
using Shouldly;
using Xunit;

namespace CdcOutbox.IntegrationTests;

/// <summary>
/// Fencing реальным клиентом: коды ошибки заблокированного продюсера и распознавание их сервисом.
/// </summary>
[Collection("integration")]
public sealed class FencingTests(IntegrationFixture fixture)
{
    private const int BrokerTransactionTimeoutMs = 6000;
    private const int BrokerAbortPeriodMs = 10_000;
    private const int BrokerAbortMarginMs = 3_000;
    private static readonly TimeSpan InitTimeout = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan OperationTimeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan BrokerAbortWait = TimeSpan.FromMilliseconds(
        BrokerTransactionTimeoutMs + BrokerAbortPeriodMs + BrokerAbortMarginMs);

    [Fact]
    public async Task ProducerFencedWhileIdle_AnyTransactionCallReportsFencing()
    {
        var topic = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(topic);
        var slotName = IntegrationFixture.NewName();
        using var previous = BuildProducer(slotName);
        using var newer = BuildProducer(slotName);
        previous.InitTransactions(InitTimeout);
        newer.InitTransactions(InitTimeout);

        // открытие транзакции проходит локально: блокировка выявляется первым обращением к координатору
        previous.BeginTransaction();
        await SwallowProduceAsync(previous, topic);

        AssertFencedByClient(Should.Throw<KafkaException>(() => previous.CommitTransaction(OperationTimeout)));
        AssertFencedByClient(Should.Throw<KafkaException>(() => previous.BeginTransaction()));
        AssertFencedByClient(Should.Throw<KafkaException>(() => previous.AbortTransaction(OperationTimeout)));
    }

    [Fact]
    public async Task TransactionAbortedByBrokerTimeout_ReportsFencing_FreshProducerSameIdRecovers()
    {
        var topic = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(topic);
        var slotName = IntegrationFixture.NewName();
        var config = OutboxProducerConfig.Build(BuildKafkaOptions(), slotName);
        config.TransactionTimeoutMs = BrokerTransactionTimeoutMs;
        // клиент требует message.timeout.ms не больше transaction.timeout.ms
        config.MessageTimeoutMs = BrokerTransactionTimeoutMs;
        using var fenced = new ProducerBuilder<byte[], byte[]>(config).Build();
        fenced.InitTransactions(InitTimeout);
        fenced.BeginTransaction();
        await fenced.ProduceAsync(topic, new Message<byte[], byte[]> { Value = [1] });

        // координатор прерывает просроченные транзакции периодической уборкой (по умолчанию раз в 10 с),
        // а клиент узнаёт об этом только следующим обращением к координатору: ждём таймаут, период и запас
        await Task.Delay(BrokerAbortWait);

        AssertFencedByClient(Should.Throw<KafkaException>(() => fenced.CommitTransaction(OperationTimeout)));
        AssertFencedByClient(Should.Throw<KafkaException>(() => fenced.BeginTransaction()));

        // срок лидерства перезапускается со свежим продюсером с тем же transactional.id:
        // инициализируется и фиксирует, запись прерванной транзакции невидима read_committed
        using var fresh = BuildProducer(slotName);
        fresh.InitTransactions(InitTimeout);
        fresh.BeginTransaction();
        await fresh.ProduceAsync(topic, new Message<byte[], byte[]> { Value = [2] });
        fresh.CommitTransaction(OperationTimeout);

        var visible = fixture.ConsumeTopic(topic, expected: 1, idleWindow: TimeSpan.FromSeconds(3));
        visible.ShouldHaveSingleItem().Message.Value.ShouldBe([2]);
    }

    [Fact]
    public async Task Publisher_FencedWhileIdle_StopsWithLeadershipLost()
    {
        var topic = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(topic);
        var slotName = IntegrationFixture.NewName();
        using var previous = BuildProducer(slotName);
        using var newer = BuildProducer(slotName);
        previous.InitTransactions(InitTimeout);
        newer.InitTransactions(InitTimeout);

        var channel = Channel.CreateBounded<OutboxMessage>(new BoundedChannelOptions(16));
        await channel.Writer.WriteAsync(IntegrationFixture.SingleByteMessage(topic, 1));
        channel.Writer.Complete();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var publishing = CreatePublisher(previous, slotName).PublishAsync(channel.Reader, cts.Token);
        var exception = await Should.ThrowAsync<LeadershipLostException>(() => publishing);

        Fencing.IsFenced(exception.InnerException!).ShouldBeTrue();
    }

    [Fact]
    public async Task RecoveryBatch_FencedWhileIdle_StopsWithLeadershipLost()
    {
        var topic = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(topic);
        var slotName = IntegrationFixture.NewName();
        using var previous = BuildProducer(slotName);
        using var newer = BuildProducer(slotName);
        previous.InitTransactions(InitTimeout);
        newer.InitTransactions(InitTimeout);

        var exception = await Should.ThrowAsync<LeadershipLostException>(
            () => CreatePublisher(previous, slotName).PublishRecoveryBatchAsync(
                [IntegrationFixture.SingleByteMessage(topic, 1)],
                CancellationToken.None));

        Fencing.IsFenced(exception.InnerException!).ShouldBeTrue();
    }

    [Fact]
    public async Task CheckpointStore_FencedWhileIdle_SaveReportsFencing()
    {
        var checkpointTopic = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(checkpointTopic);
        var slotName = IntegrationFixture.NewName();
        using var previous = BuildProducer(slotName);
        using var newer = BuildProducer(slotName);
        previous.InitTransactions(InitTimeout);
        newer.InitTransactions(InitTimeout);

        var exception = await Should.ThrowAsync<KafkaException>(
            () => CreateCheckpointStore(previous, slotName, checkpointTopic)
                .SaveTransactionAsync(new CheckpointState(0x100UL, 741852963L, 1), CancellationToken.None));

        Fencing.IsFenced(exception).ShouldBeTrue();
    }

    private KafkaOptions BuildKafkaOptions() =>
        fixture.BuildOptions<KafkaOptions>(KafkaOptions.ConfigurationSection).Value;

    private IProducer<byte[], byte[]> BuildProducer(string slotName) =>
        new ProducerBuilder<byte[], byte[]>(OutboxProducerConfig.Build(BuildKafkaOptions(), slotName)).Build();

    private OutboxPublisher CreatePublisher(IProducer<byte[], byte[]> producer, string slotName)
    {
        var metrics = new OutboxMetrics(new CollectorRegistry(), slotName);
        var progress = new ReplicationProgress();
        progress.SetIdentity(new ClusterIdentity(741852963L, 1));
        return new OutboxPublisher(
            producer,
            Options.Create(new ProcessorOptions { BatchSize = 16, RetryDelaySeconds = 1, CheckpointIntervalSeconds = 5 }),
            TimeProvider.System,
            metrics,
            progress,
            CreateCheckpointStore(producer, slotName, IntegrationFixture.NewName()),
            fixture.CreateMalformedMessageHandler(metrics),
            NullLogger<OutboxPublisher>.Instance);
    }

    private CheckpointStore CreateCheckpointStore(IProducer<byte[], byte[]> producer, string slotName, string checkpointTopic) =>
        new(
            producer,
            fixture.BuildOptions<KafkaOptions>(
                KafkaOptions.ConfigurationSection,
                (KafkaOptions.ConfigurationSection + ":CheckpointTopic", checkpointTopic)),
            Options.Create(new ReplicationOptions { SlotName = slotName }),
            TimeProvider.System,
            NullLogger<CheckpointStore>.Instance);

    private static void AssertFencedByClient(KafkaException exception)
    {
        exception.Error.Code.ShouldBe(ErrorCode.Local_Fenced);
        Fencing.IsFenced(exception).ShouldBeTrue();
    }

    private static async Task SwallowProduceAsync(IProducer<byte[], byte[]> producer, string topic)
    {
        try
        {
            await producer.ProduceAsync(topic, new Message<byte[], byte[]> { Value = [1] });
        }
        catch (Exception)
        {
            // отчёт о доставке заблокированного продюсера не является кодом fencing
        }
    }
}
