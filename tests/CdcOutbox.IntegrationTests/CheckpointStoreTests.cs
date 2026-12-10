using System.Text;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Kafka;
using Confluent.Kafka;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Shouldly;
using Xunit;

namespace CdcOutbox.IntegrationTests;

[Collection("integration")]
public sealed class CheckpointStoreTests(IntegrationFixture fixture)
{
    private const long SystemIdentifier = 741852963L;
    private const int Timeline = 1;

    [Fact]
    public async Task Save_ThenReadLatest_ReturnsLatestBySlotKey()
    {
        var topicName = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(topicName);
        var store = CreateStore(topicName, "it_slot");

        await store.SaveTransactionAsync(State(0x123), CancellationToken.None);
        store.ReadLatest(CancellationToken.None).ShouldBe(State(0x123));

        await store.SaveTransactionAsync(State(0x456), CancellationToken.None);
        store.ReadLatest(CancellationToken.None).ShouldBe(State(0x456));
    }

    [Fact]
    public async Task ReadLatest_EmptyTopic_ReturnsNull()
    {
        var topicName = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(topicName);
        var store = CreateStore(topicName, "it_slot");

        store.ReadLatest(CancellationToken.None).ShouldBeNull();
    }

    [Fact]
    public async Task ReadLatest_IgnoresForeignSlotKeys()
    {
        var topicName = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(topicName);
        var store = CreateStore(topicName, "it_slot");
        await store.SaveTransactionAsync(State(0x100), CancellationToken.None);

        await ProduceRawAsync(topicName, "other_slot", RecordJson("other_slot", "0/999"));

        store.ReadLatest(CancellationToken.None).ShouldBe(State(0x100));
    }

    [Fact]
    public async Task ReadLatest_BrokenValue_FailsWithOffset()
    {
        var topicName = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(topicName);
        var store = CreateStore(topicName, "it_slot");

        await ProduceRawAsync(topicName, "it_slot", "не json");

        var error = Should.Throw<InvalidOperationException>(
            () => store.ReadLatest(CancellationToken.None));
        error.Message.ShouldContain("не разбирается");
    }

    [Fact]
    public async Task ReadLatest_DoesNotSeeAbortedTransactionRecord()
    {
        var topicName = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(topicName);
        var store = CreateStore(topicName, "it_slot");

        // прерванная транзакция с «новым» checkpoint того же ключа: read_committed
        // не должен её видеть — иначе новый лидер принял бы незафиксированный LSN
        using var fenced = new ProducerBuilder<byte[], byte[]>(
            OutboxProducerConfig.Build(
                fixture.BuildOptions<KafkaOptions>(
                    KafkaOptions.ConfigurationSection,
                    (KafkaOptions.ConfigurationSection + ":CheckpointTopic", topicName)).Value,
                $"it-aborted-{Guid.NewGuid():N}")).Build();
        fenced.InitTransactions(TimeSpan.FromSeconds(30));
        fenced.BeginTransaction();
        await fenced.ProduceAsync(
            new TopicPartition(topicName, new Partition(0)),
            new Message<byte[], byte[]>
            {
                Key = Encoding.UTF8.GetBytes("it_slot"),
                Value = Encoding.UTF8.GetBytes(RecordJson("it_slot", "0/9999")),
            },
            CancellationToken.None);
        fenced.AbortTransaction(TimeSpan.FromSeconds(30));

        await store.SaveTransactionAsync(State(0x200), CancellationToken.None);

        store.ReadLatest(CancellationToken.None).ShouldBe(State(0x200));
    }

    [Fact]
    public async Task TwoSlots_SharedTopic_CheckpointsIsolatedBySlotKey()
    {
        var topicName = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(topicName);
        var slotA = IntegrationFixture.NewName();
        var slotB = IntegrationFixture.NewName();

        // продюсер каждого слота свой, transactional.id выводится формулой от
        // слота — как две пары экземпляров разных слотов на общем топике
        using var producerA = BuildTransactionalProducer(slotA);
        using var producerB = BuildTransactionalProducer(slotB);
        var storeA = CreateStore(topicName, slotA, producerA);
        var storeB = CreateStore(topicName, slotB, producerB);

        await storeA.SaveTransactionAsync(State(0x111), CancellationToken.None);
        await storeB.SaveTransactionAsync(State(0x222), CancellationToken.None);
        await storeA.SaveTransactionAsync(State(0x333), CancellationToken.None);

        // записи обоих слотов живут в партиции 0 под своими ключами: ReadLatest
        // каждого слота видит только свой последний checkpoint
        storeA.ReadLatest(CancellationToken.None).ShouldBe(State(0x333));
        storeB.ReadLatest(CancellationToken.None).ShouldBe(State(0x222));
    }

    private static CheckpointState State(ulong lsn) => new(lsn, SystemIdentifier, Timeline);

    // полная запись checkpoint в wire-формате — без ручной сборки через кодировщик стора
    private static string RecordJson(string slotName, string lsn) =>
        $"{{\"slotName\":\"{slotName}\",\"lsn\":\"{lsn}\",\"savedAtUtc\":\"2026-11-01T07:30:00Z\"," +
        $"\"systemIdentifier\":{SystemIdentifier},\"timeline\":{Timeline}}}";

    private CheckpointStore CreateStore(string topicName, string slotName) =>
        CreateStore(topicName, slotName, fixture.TransactionalProducer);

    private CheckpointStore CreateStore(string topicName, string slotName, IProducer<byte[], byte[]> producer) =>
        new(
            producer,
            fixture.BuildOptions<KafkaOptions>(
                KafkaOptions.ConfigurationSection,
                (KafkaOptions.ConfigurationSection + ":CheckpointTopic", topicName)),
            Options.Create(new ReplicationOptions { SlotName = slotName }),
            TimeProvider.System,
            NullLogger<CheckpointStore>.Instance);

    private IProducer<byte[], byte[]> BuildTransactionalProducer(string slotName)
    {
        var producer = new ProducerBuilder<byte[], byte[]>(
            OutboxProducerConfig.Build(
                fixture.BuildOptions<KafkaOptions>(KafkaOptions.ConfigurationSection).Value,
                slotName)).Build();
        producer.InitTransactions(TimeSpan.FromSeconds(30));
        return producer;
    }

    private async Task ProduceRawAsync(string topicName, string key, string value) =>
        await fixture.Producer.ProduceAsync(
            new TopicPartition(topicName, new Partition(0)),
            new Message<byte[], byte[]> { Key = Encoding.UTF8.GetBytes(key), Value = Encoding.UTF8.GetBytes(value) },
            CancellationToken.None);
}
