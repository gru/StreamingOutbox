using System.Buffers.Binary;
using System.Text;
using CdcOutbox.Core;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Replication;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Shouldly;
using Xunit;

namespace CdcOutbox.UnitTests;

public sealed class WalOutboxFrameCodecTests
{
    private const int HeaderBytes = 8;

    [Fact]
    public void EncodeDecode_SingleMessageWithAllFields_RoundTripsExactHeaderAndPayload()
    {
        var createdAt = new DateTime(2026, 11, 24, 15, 30, 45, 123, DateTimeKind.Utc).AddTicks(4560);
        var original = new OutboxMessage
        {
            Id = 42_000_000_123L,
            Topic = "payments.events",
            Key = Encoding.UTF8.GetBytes("order-99"),
            Body = Encoding.UTF8.GetBytes("{\"amount\":1500,\"currency\":\"RUB\",\"note\":\"привет\"}"),
            Headers = "{\"traceId\":\"abc-123\"}",
            Partition = 7,
            ProducerKey = "payments-primary",
            CreatedAt = createdAt,
        };

        var frame = WalOutboxFrameCodec.Encode([original]);

        frame[0].ShouldBe((byte)'O');
        frame[1].ShouldBe((byte)'B');
        frame[2].ShouldBe((byte)'X');
        frame[3].ShouldBe(WalOutboxFrameCodec.FormatVersion);
        BinaryPrimitives.ReadInt32BigEndian(frame.AsSpan(4, 4)).ShouldBe(1);

        var decoded = new List<OutboxMessage>();
        var count = WalOutboxFrameCodec.Decode(frame, decoded);

        count.ShouldBe(1);
        var actual = decoded.Single();
        actual.Id.ShouldBe(original.Id);
        actual.Topic.ShouldBe(original.Topic);
        actual.Key.ShouldBe(original.Key);
        actual.Body.ShouldBe(original.Body);
        actual.Headers.ShouldBe(original.Headers);
        actual.Partition.ShouldBe(7);
        actual.ProducerKey.ShouldBe("payments-primary");
        actual.CreatedAt.ShouldBe(createdAt);
        actual.CreatedAt.Kind.ShouldBe(DateTimeKind.Utc);
    }

    [Fact]
    public void EncodeDecode_BatchSuperFrame_PreservesOrderOptionalFieldsAndEmptyPayloads()
    {
        var messages = new[]
        {
            new OutboxMessage
            {
                Id = 1,
                Topic = "t1",
                Key = Array.Empty<byte>(),
                Body = Array.Empty<byte>(),
                Headers = "{}",
                Partition = null,
                ProducerKey = null,
                CreatedAt = new DateTime(2026, 11, 24, 10, 0, 0, DateTimeKind.Utc),
            },
            new OutboxMessage
            {
                Id = 2,
                Topic = "t2",
                Key = [1, 2, 3],
                Body = [4, 5, 6, 7],
                Headers = "{\"k\":\"v\"}",
                Partition = 0,
                ProducerKey = null,
                CreatedAt = new DateTime(2026, 11, 24, 10, 0, 1, DateTimeKind.Utc),
            },
            new OutboxMessage
            {
                Id = 3,
                Topic = "t3",
                Key = Encoding.UTF8.GetBytes("k3"),
                Body = Encoding.UTF8.GetBytes("b3"),
                Headers = "{}",
                Partition = null,
                ProducerKey = "p3",
                CreatedAt = new DateTime(2026, 11, 24, 10, 0, 2, DateTimeKind.Utc),
            },
        };

        var frame = WalOutboxFrameCodec.Encode(messages);
        var decoded = new List<OutboxMessage>();

        var count = WalOutboxFrameCodec.Decode(frame, decoded);

        count.ShouldBe(3);
        decoded.Select(m => m.Id).ShouldBe([1L, 2L, 3L]);
        decoded[0].Key.ShouldBeEmpty();
        decoded[0].Body.ShouldBeEmpty();
        decoded[0].Partition.ShouldBeNull();
        decoded[0].ProducerKey.ShouldBeNull();
        decoded[1].Partition.ShouldBe(0);
        decoded[1].ProducerKey.ShouldBeNull();
        decoded[2].Partition.ShouldBeNull();
        decoded[2].ProducerKey.ShouldBe("p3");
    }

    [Fact]
    public void Decode_UnsupportedVersionByte_ThrowsFormatException()
    {
        var frame = WalOutboxFrameCodec.Encode([CreateSampleMessage()]);
        frame[3] = 2;

        var exception = Should.Throw<FormatException>(() => WalOutboxFrameCodec.Decode(frame, []));
        exception.Message.ShouldContain("версия");
    }

    [Fact]
    public void Decode_InvalidMagicTruncatedOrTrailingBytes_ThrowsFormatException()
    {
        var valid = WalOutboxFrameCodec.Encode([CreateSampleMessage()]);

        var wrongMagic = valid.ToArray();
        wrongMagic[0] = (byte)'X';
        Should.Throw<FormatException>(() => WalOutboxFrameCodec.Decode(wrongMagic, []));

        var truncated = valid[..^3];
        Should.Throw<FormatException>(() => WalOutboxFrameCodec.Decode(truncated, []));

        var withTrailing = valid.Concat(new byte[] { 0xFF }).ToArray();
        Should.Throw<FormatException>(() => WalOutboxFrameCodec.Decode(withTrailing, []));

        var zeroCount = valid.ToArray();
        BinaryPrimitives.WriteInt32BigEndian(zeroCount.AsSpan(4, 4), 0);
        Should.Throw<FormatException>(() => WalOutboxFrameCodec.Decode(zeroCount, []));

        var negativeLength = valid.ToArray();
        BinaryPrimitives.WriteInt32BigEndian(negativeLength.AsSpan(25, 4), -1);
        Should.Throw<FormatException>(() => WalOutboxFrameCodec.Decode(negativeLength, []));
    }

    [Fact]
    public void Decode_BoundaryValues_RoundTrips()
    {
        var beforeEpoch = new DateTime(1969, 12, 31, 23, 59, 59, DateTimeKind.Utc).AddTicks(9990);
        var messages = new[]
        {
            new OutboxMessage
            {
                Id = long.MinValue,
                Topic = string.Empty,
                Key = [],
                Body = [],
                Headers = string.Empty,
                CreatedAt = new DateTime(0, DateTimeKind.Utc),
            },
            new OutboxMessage
            {
                Id = long.MaxValue,
                Topic = "t",
                Key = [1],
                Body = [2],
                Headers = "{}",
                Partition = int.MinValue,
                ProducerKey = string.Empty,
                CreatedAt = beforeEpoch,
            },
        };

        var decoded = new List<OutboxMessage>();
        WalOutboxFrameCodec.Decode(WalOutboxFrameCodec.Encode(messages), decoded);

        decoded.Count.ShouldBe(2);
        decoded[0].Id.ShouldBe(long.MinValue);
        decoded[0].Topic.ShouldBe(string.Empty);
        decoded[0].Headers.ShouldBe(string.Empty);
        decoded[0].Partition.ShouldBeNull();
        decoded[0].ProducerKey.ShouldBeNull();
        decoded[0].CreatedAt.ShouldBe(new DateTime(0, DateTimeKind.Utc));
        decoded[1].Id.ShouldBe(long.MaxValue);
        decoded[1].Partition.ShouldBe(int.MinValue);
        decoded[1].ProducerKey.ShouldBe(string.Empty);
        decoded[1].CreatedAt.ShouldBe(beforeEpoch);
    }

    [Fact]
    public void Decode_TimestampOutsideDateTimeRange_ThrowsFormatException()
    {
        var frame = WalOutboxFrameCodec.Encode([CreateSampleMessage()]);
        BinaryPrimitives.WriteInt64BigEndian(frame.AsSpan(16, 8), long.MinValue);

        Should.Throw<FormatException>(() => WalOutboxFrameCodec.Decode(frame, []));
    }

    [Fact]
    public void Decode_DefectInLaterMessage_LeavesDestinationUnchanged()
    {
        var messageBytes = WalOutboxFrameCodec.Encode([CreateSampleMessage()]).Length - HeaderBytes;
        var frame = WalOutboxFrameCodec.Encode(
            [CreateSampleMessage(1), CreateSampleMessage(2), CreateSampleMessage(3)]);

        // обрыв внутри третьего сообщения: два предыдущих уже декодированы
        var truncated = frame[..(frame.Length - messageBytes - 5)];

        var destination = new List<OutboxMessage>();
        Should.Throw<FormatException>(() => WalOutboxFrameCodec.Decode(truncated, destination));
        destination.ShouldBeEmpty();

        var preFilled = new List<OutboxMessage> { CreateSampleMessage(99) };
        Should.Throw<FormatException>(() => WalOutboxFrameCodec.Decode(truncated, preFilled));
        preFilled.ShouldHaveSingleItem().Id.ShouldBe(99);
    }

    [Fact]
    public void Decode_TrailingBytesAfterDecodedMessages_RollsBackDestination()
    {
        var frame = WalOutboxFrameCodec.Encode([CreateSampleMessage(1), CreateSampleMessage(2)])
            .Concat(new byte[] { 0xFF })
            .ToArray();

        var destination = new List<OutboxMessage>();
        Should.Throw<FormatException>(() => WalOutboxFrameCodec.Decode(frame, destination));
        destination.ShouldBeEmpty();
    }

    [Fact]
    public void Decode_AllocatesOnlyMessageAndPayloadPerMessage()
    {
        const int messageCount = 100;
        const int iterations = 200;
        var frame = WalOutboxFrameCodec.Encode(
            Enumerable.Range(0, messageCount).Select(_ => CreateSampleMessage()).ToArray());
        WalOutboxFrameCodec.Decode(frame, new List<OutboxMessage>(messageCount));

        var destination = new List<OutboxMessage>(iterations * messageCount);
        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var iteration = 0; iteration < iterations; iteration++)
        {
            WalOutboxFrameCodec.Decode(frame, destination);
        }

        var allocatedPerMessage = (GC.GetAllocatedBytesForCurrentThread() - before) / (double)(iterations * messageCount);
        allocatedPerMessage.ShouldBeLessThan(400);
    }

    [Fact]
    public void AddCdcOutbox_EmptyPrefix_FailsOptionsValidation()
    {
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["CdcOutbox:Postgres:ConnectionString"] = "Host=localhost;Database=outbox;Username=sys_replication",
                ["CdcOutbox:Replication:SlotName"] = "outbox_slot",
                ["CdcOutbox:Replication:PublicationName"] = "outbox_wal_publication",
                ["CdcOutbox:Kafka:BootstrapServers"] = "localhost:9092",
                ["CdcOutbox:Storage:WalMessagePrefix"] = "",
            })
            .Build();

        var services = new ServiceCollection();
        services.AddCdcOutbox(config);
        using var provider = services.BuildServiceProvider();

        var error = Should.Throw<OptionsValidationException>(
            () => _ = provider.GetRequiredService<IOptions<OutboxStorageOptions>>().Value);
        error.Failures.ShouldContain(failure => failure.Contains("WalMessagePrefix"));
    }

    private static OutboxMessage CreateSampleMessage(long id = 10) =>
        new()
        {
            Id = id,
            Topic = "orders.events",
            Key = Encoding.UTF8.GetBytes("k"),
            Body = Encoding.UTF8.GetBytes("body"),
            Headers = "{}",
            CreatedAt = new DateTime(2026, 11, 24, 12, 0, 0, DateTimeKind.Utc),
        };
}
