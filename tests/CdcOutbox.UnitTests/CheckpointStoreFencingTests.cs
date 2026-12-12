using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Redundancy;
using Confluent.Kafka;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Shouldly;
using Xunit;

namespace CdcOutbox.UnitTests;

public sealed class CheckpointStoreFencingTests
{
    private static readonly CheckpointState Checkpoint = new(0x100UL, 741852963L, 1);

    [Fact]
    public async Task Save_FencedAbort_SurfacesFencing()
    {
        // последовательность реального клиента простаивающего продюсера: очередь очищена,
        // код fencing отвечает только откат
        var producer = new FakeProducer((_, _) => Task.FromException<DeliveryResult<byte[], byte[]>>(
            new ProduceException<byte[], byte[]>(new Error(ErrorCode.Local_PurgeQueue), new DeliveryResult<byte[], byte[]>())))
        {
            OnAbort = static () => new KafkaException(new Error(ErrorCode.Local_Fenced)),
        };

        var exception = await Should.ThrowAsync<KafkaException>(
            () => CreateStore(producer).SaveTransactionAsync(Checkpoint, CancellationToken.None));

        Fencing.IsFenced(exception).ShouldBeTrue();
        producer.TransactionCalls.ShouldBe(["begin", "abort"]);
    }

    [Fact]
    public async Task Save_FailedAbortWithoutFencing_RequiresProducerRecovery()
    {
        // последовательность реального клиента при недоступном координаторе: commit требует отката,
        // откат не завершается («Timed out waiting for operation to finish, retry call to resume»)
        var producer = new FakeProducer
        {
            OnCommit = static () => new KafkaTxnRequiresAbortException(new Error(ErrorCode.Local_TimedOut)),
            OnAbort = static () => new KafkaRetriableException(new Error(ErrorCode.Local_TimedOut)),
        };

        var exception = await Should.ThrowAsync<ProducerRecoveryRequiredException>(
            () => CreateStore(producer).SaveTransactionAsync(Checkpoint, CancellationToken.None));

        exception.InnerException.ShouldBeOfType<KafkaRetriableException>();
        exception.TransactionError.ShouldBeOfType<KafkaTxnRequiresAbortException>();
        producer.TransactionCalls.ShouldBe(["begin", "commit", "abort"]);
    }

    [Theory]
    [InlineData(ErrorCode.Local_TimedOut)]
    [InlineData(ErrorCode.Local_Resolve)]
    public async Task Save_FencedCommitWithFailedAbort_SurfacesFencing(ErrorCode abortCode)
    {
        // транзакция упала по fencing, откат — по другой причине: вызывающему уходит fencing транзакции
        var producer = new FakeProducer
        {
            OnCommit = static () => new KafkaException(new Error(ErrorCode.Local_Fenced)),
            OnAbort = () => new KafkaException(new Error(abortCode)),
        };

        var exception = await Should.ThrowAsync<KafkaException>(
            () => CreateStore(producer).SaveTransactionAsync(Checkpoint, CancellationToken.None));

        Fencing.IsFenced(exception).ShouldBeTrue();
        producer.TransactionCalls.ShouldBe(["begin", "commit", "abort"]);
    }

    [Theory]
    [InlineData(ErrorCode.Local_Conflict)]
    [InlineData(ErrorCode.Local_State)]
    public async Task Save_BeginFailsWithoutFencing_RequiresProducerRecovery(ErrorCode code)
    {
        var producer = new FakeProducer { OnBegin = () => new KafkaException(new Error(code)) };

        var exception = await Should.ThrowAsync<ProducerRecoveryRequiredException>(
            () => CreateStore(producer).SaveTransactionAsync(Checkpoint, CancellationToken.None));

        Fencing.IsFenced(exception.InnerException!).ShouldBeFalse();
        producer.TransactionCalls.ShouldBeEmpty();
    }

    [Theory]
    [InlineData(ErrorCode.Local_Fenced)]
    [InlineData(ErrorCode.ProducerFenced)]
    public async Task Save_FencedBegin_SurfacesFencing(ErrorCode code)
    {
        // fencing уходит вызывающему сырым: его классифицируют вызывающие
        var producer = new FakeProducer { OnBegin = () => new KafkaException(new Error(code)) };

        var exception = await Should.ThrowAsync<KafkaException>(
            () => CreateStore(producer).SaveTransactionAsync(Checkpoint, CancellationToken.None));

        Fencing.IsFenced(exception).ShouldBeTrue();
        producer.TransactionCalls.ShouldBeEmpty();
    }

    private static CheckpointStore CreateStore(IProducer<byte[], byte[]> producer) =>
        new(
            producer,
            Options.Create(new KafkaOptions()),
            Options.Create(new ReplicationOptions { SlotName = "it_slot" }),
            TimeProvider.System,
            NullLogger<CheckpointStore>.Instance);
}
