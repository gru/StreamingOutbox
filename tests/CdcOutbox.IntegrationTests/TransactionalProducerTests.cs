using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Redundancy;
using Confluent.Kafka;
using Shouldly;
using Xunit;

namespace CdcOutbox.IntegrationTests;

/// <summary>
/// Платформенное допущение пересоздания продюсера на период лидерства:
/// повторный InitTransactions на готовом экземпляре невалиден, свежий
/// экземпляр с тем же transactional.id инициализируется — бамп эпохи
/// в координаторе транзакций fenced'ит прежний экземпляр и отбрасывает
/// его брошенную транзакцию.
/// </summary>
[Collection("integration")]
public sealed class TransactionalProducerTests(IntegrationFixture fixture)
{
    private const int BrokerDefaultTransactionMaxTimeoutMs = 900_000;

    // один transactional.id на тест: оба экземпляра строятся от одного слота
    private readonly string _slotName = $"it-reinit-{Guid.NewGuid():N}";

    [Fact]
    public void InitTransactions_SecondCallOnReadyInstance_ThrowsInvalidState()
    {
        using var producer = BuildProducer();
        producer.InitTransactions(TimeSpan.FromSeconds(30));

        // повторное лидерство тем же процессом без пересоздания продюсера —
        // именно это роняло хост до пересоздания продюсера на каждый период лидерства
        var error = Should.Throw<KafkaException>(() => producer.InitTransactions(TimeSpan.FromSeconds(30)));
        error.Message.ShouldContain("Operation not valid in state");
    }

    [Fact]
    public void InitTransactions_TimeoutAboveBrokerLimit_ReportsInvalidTransactionTimeout()
    {
        var config = OutboxProducerConfig.Build(
            fixture.BuildOptions<KafkaOptions>(KafkaOptions.ConfigurationSection).Value,
            _slotName);
        config.TransactionTimeoutMs = BrokerDefaultTransactionMaxTimeoutMs + 60_000;

        using var producer = new ProducerBuilder<byte[], byte[]>(config).Build();
        var exception = Should.Throw<KafkaException>(() => producer.InitTransactions(TimeSpan.FromSeconds(30)));

        exception.Error.Code.ShouldBe(ErrorCode.InvalidTransactionTimeout);
        exception.Error.IsFatal.ShouldBeTrue();
    }

    [Fact]
    public async Task InitTransactions_FreshInstance_SameTransactionalId_SucceedsAndFencesPrevious()
    {
        var topicName = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(topicName);
        var first = BuildProducer();
        try
        {
            first.InitTransactions(TimeSpan.FromSeconds(30));
            first.BeginTransaction();
            await first.ProduceAsync(
                new TopicPartition(topicName, new Partition(0)),
                new Message<byte[], byte[]>(),
                CancellationToken.None);

            // следующий период лидерства: новый экземпляр, тот же transactional.id — бамп
            // эпохи; открытая транзакция прежнего экземпляра (механика
            // «опоздавшего commit») отклоняется координатором fencing'ом
            using var second = BuildProducer();
            second.InitTransactions(TimeSpan.FromSeconds(30));

            // fencing открытой транзакции: код реального клиента распознаётся сервисом
            var fenced = Should.Throw<KafkaException>(() => first.CommitTransaction(TimeSpan.FromSeconds(30)));
            fenced.Error.Code.ShouldBe(ErrorCode.Local_Fenced);
            Fencing.IsFenced(fenced).ShouldBeTrue();
            Fencing.IsFenced(Should.Throw<KafkaException>(() => first.BeginTransaction())).ShouldBeTrue();
        }
        finally
        {
            first.Dispose();
        }
    }

    [Fact]
    public async Task UnfinishedTransaction_DisposedInstance_FreshProducerRecoversAndAbandonedRecordsStayInvisible()
    {
        var topicName = IntegrationFixture.NewName();
        await fixture.CreateTopicAsync(topicName);

        // непригодный продюсер освобождается вместе со скоупом срока с незакрытой транзакцией
        using (var abandoned = BuildProducer())
        {
            abandoned.InitTransactions(TimeSpan.FromSeconds(30));
            abandoned.BeginTransaction();
            await abandoned.ProduceAsync(
                new TopicPartition(topicName, new Partition(0)),
                new Message<byte[], byte[]> { Value = [1] },
                CancellationToken.None);
        }

        // новый срок: свежий экземпляр с тем же transactional.id — бамп эпохи
        // отбрасывает брошенную транзакцию, запись непригодного не видна read_committed
        using var fresh = BuildProducer();
        fresh.InitTransactions(TimeSpan.FromSeconds(30));
        fresh.BeginTransaction();
        await fresh.ProduceAsync(
            new TopicPartition(topicName, new Partition(0)),
            new Message<byte[], byte[]> { Value = [2] },
            CancellationToken.None);
        fresh.CommitTransaction(TimeSpan.FromSeconds(30));

        var visible = fixture.ConsumeTopic(topicName, expected: 1, idleWindow: TimeSpan.FromSeconds(3));

        visible.ShouldHaveSingleItem().Message.Value.ShouldBe([2]);
    }

    private IProducer<byte[], byte[]> BuildProducer() =>
        new ProducerBuilder<byte[], byte[]>(
            OutboxProducerConfig.Build(
                fixture.BuildOptions<KafkaOptions>(KafkaOptions.ConfigurationSection).Value,
                _slotName)).Build();
}
