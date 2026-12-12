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
    public async Task Save_FailedAbort_KeepsOriginalError()
    {
        var producer = new FakeProducer
        {
            OnCommit = static () => new KafkaException(new Error(ErrorCode.Local_Inconsistent)),
            OnAbort = static () => new KafkaException(new Error(ErrorCode.Local_TimedOut)),
        };

        var exception = await Should.ThrowAsync<KafkaException>(
            () => CreateStore(producer).SaveTransactionAsync(Checkpoint, CancellationToken.None));

        exception.Error.Code.ShouldBe(ErrorCode.Local_Inconsistent);
    }

    private static CheckpointStore CreateStore(IProducer<byte[], byte[]> producer) =>
        new(
            producer,
            Options.Create(new KafkaOptions()),
            Options.Create(new ReplicationOptions { SlotName = "it_slot" }),
            TimeProvider.System,
            NullLogger<CheckpointStore>.Instance);
}
