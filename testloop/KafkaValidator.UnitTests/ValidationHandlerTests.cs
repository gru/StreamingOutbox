using Confluent.Kafka;
using KafkaValidator.Kafka;
using KafkaValidator.Metrics;
using KafkaValidator.Validation;
using Shouldly;
using Xunit;

namespace KafkaValidator.UnitTests;

[Collection("prometheus-registry")]
public class ValidationHandlerTests
{
    private static readonly Guid Run1 = Guid.Parse("00000000-0000-7000-8000-0000000000c1");

    [Fact]
    public void Handle_SamePositionReadTwice_CountedOnce()
    {
        var (handler, registry) = Create();
        handler.Handle(Record(partition: 0, offset: 5, id: 1));
        handler.Handle(Record(partition: 0, offset: 5, id: 1));

        registry.GetRun(Run1)!.Records.ShouldBe(1);
        registry.RecordsTotal.ShouldBe(1);
    }

    [Fact]
    public void Handle_RewindToStart_ReReadRecordsNotCountedAgain()
    {
        var (handler, registry) = Create();
        handler.Handle(Record(partition: 1, offset: 0, id: 1));
        handler.Handle(Record(partition: 1, offset: 1, id: 2));
        handler.Handle(Record(partition: 1, offset: 2, id: 3));
        handler.Handle(Record(partition: 1, offset: 0, id: 1));
        handler.Handle(Record(partition: 1, offset: 1, id: 2));
        handler.Handle(Record(partition: 1, offset: 2, id: 3));
        handler.Handle(Record(partition: 1, offset: 3, id: 1));
        handler.Handle(Record(partition: 1, offset: 4, id: 2));

        var run = registry.GetRun(Run1)!;
        run.Records.ShouldBe(5);
        run.UniqueIds.ShouldBe(3);
        run.DuplicateRecords.ShouldBe(2);
        registry.RecordsTotal.ShouldBe(5);
    }

    [Fact]
    public void Handle_SameOffsetInOtherPartition_Counted()
    {
        var (handler, registry) = Create();
        handler.Handle(Record(partition: 0, offset: 5, id: 1));
        handler.Handle(Record(partition: 2, offset: 5, id: 1));

        var run = registry.GetRun(Run1)!;
        run.Records.ShouldBe(2);
        run.DuplicateRecords.ShouldBe(1);
    }

    [Fact]
    public void Handle_SamePositionMalformedTwice_ParseErrorCountedOnce()
    {
        var (handler, registry) = Create();
        handler.Handle(Raw(partition: 0, offset: 7, "not json"));
        handler.Handle(Raw(partition: 0, offset: 7, "not json"));

        registry.ParseErrors.ShouldBe(1);
        registry.RecordsTotal.ShouldBe(1);
    }


    private static (ValidationHandler Handler, RunRegistry Registry) Create()
    {
        var registry = new RunRegistry();
        return (new ValidationHandler(registry, new KafkaValidatorMetrics()), registry);
    }

    private static ConsumeResult<byte[], byte[]> Record(int partition, long offset, long id) =>
        Raw(partition, offset,
            $$"""{"id":{{id}},"runId":"{{Run1}}","eventType":"TestEvent","payload":"x","timestamp":"2026-12-10T12:00:00.000Z"}""");

    private static ConsumeResult<byte[], byte[]> Raw(int partition, long offset, string body) =>
        new()
        {
            TopicPartitionOffset = new TopicPartitionOffset("outbox.events", partition, offset),
            Message = new Message<byte[], byte[]> { Value = System.Text.Encoding.UTF8.GetBytes(body) },
        };
}
