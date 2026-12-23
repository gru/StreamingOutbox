using System.Buffers.Binary;
using System.Text;
using CdcOutbox.Core.Replication;
using CdcOutbox.Writer;
using Shouldly;
using Xunit;
using ServiceMessage = CdcOutbox.Core.OutboxMessage;

namespace CdcOutbox.UnitTests;

public sealed class ObxFrameEncoderTests
{
    private static readonly DateTime CreatedAt = new DateTime(2026, 12, 23, 10, 20, 30, 123, DateTimeKind.Utc).AddTicks(4560);

    [Fact]
    public void Encode_MessageWithAllFields_WritesObxV1LayoutInBigEndian()
    {
        var message = new OutboxMessage
        {
            Id = 42_000_000_123L,
            Topic = "payments.events",
            Key = [0x0a, 0x0b],
            Body = Encoding.UTF8.GetBytes("{\"amount\":1500,\"note\":\"привет\"}"),
            Headers = new OutboxHeaders().Add("traceId", "abc-123").Add("источник", "заказы"),
            Partition = 7,
            ProducerKey = "payments-primary",
        };

        var frame = ObxFrameEncoder.Encode([message], CreatedAt);

        var reader = new FrameReader(frame);
        reader.Bytes(4).ShouldBe([(byte)'O', (byte)'B', (byte)'X', ObxFrameEncoder.FormatVersion]);
        reader.Int32().ShouldBe(1);
        reader.Int64().ShouldBe(message.Id);
        reader.Int64().ShouldBe((CreatedAt - DateTime.UnixEpoch).Ticks / 10);
        reader.Byte().ShouldBe((byte)0b11);
        reader.Int32().ShouldBe(7);
        reader.LengthPrefixed().ShouldBe(Encoding.UTF8.GetBytes(message.Topic));
        reader.LengthPrefixed().ShouldBe(message.Key);
        reader.LengthPrefixed().ShouldBe(message.Body);
        reader.LengthPrefixed().ShouldBe(Encoding.UTF8.GetBytes(message.Headers.ToJson()));
        reader.LengthPrefixed().ShouldBe(Encoding.UTF8.GetBytes(message.ProducerKey!));
        reader.Remaining.ShouldBe(0);
    }

    [Fact]
    public void Encode_MessageWithoutOptionalFields_WritesZeroFlagsAndEmptyPayloads()
    {
        var message = new OutboxMessage { Id = 1, Topic = "t" };

        var frame = ObxFrameEncoder.Encode([message], CreatedAt);

        // заголовок кадра 8 + id 8 + метка 8 + flags 1 + topic 4+1 + key 4 + body 4 + headers 4+2
        frame.Length.ShouldBe(8 + 8 + 8 + 1 + 4 + 1 + 4 + 4 + 4 + 2);
        var reader = new FrameReader(frame);
        reader.Bytes(8).ShouldBe(
            [(byte)'O', (byte)'B', (byte)'X', ObxFrameEncoder.FormatVersion, 0, 0, 0, 1]);
        reader.Int64().ShouldBe(1);
        reader.Int64().ShouldBe((CreatedAt - DateTime.UnixEpoch).Ticks / 10);
        reader.Byte().ShouldBe((byte)0);
        reader.LengthPrefixed().ShouldBe([(byte)'t']);
        reader.LengthPrefixed().ShouldBe([]);
        reader.LengthPrefixed().ShouldBe([]);
        reader.LengthPrefixed().ShouldBe(Encoding.UTF8.GetBytes("{}"));
        reader.Remaining.ShouldBe(0);
    }

    [Fact]
    public void Encode_Messages_MatchesServiceCodecBytesAndServiceDecoder()
    {
        var messages = new[]
        {
            new OutboxMessage { Id = 1, Topic = "t1" },
            new OutboxMessage
            {
                Id = 2,
                Topic = "t2",
                Key = [1, 2],
                Body = [3, 4],
                Partition = 0,
                Headers = new OutboxHeaders().Add("n", "2"),
            },
            new OutboxMessage
            {
                Id = 3,
                Topic = "t3",
                Partition = 5,
                ProducerKey = "p3",
                Headers = OutboxHeaders.FromJson("{\"a\":\"б\",\"a\":\"в\"}"),
            },
        };

        var frame = ObxFrameEncoder.Encode(messages, CreatedAt);

        frame.ShouldBe(WalOutboxFrameCodec.Encode(messages.Select(ToServiceMessage).ToArray()));

        var decoded = new List<ServiceMessage>();
        WalOutboxFrameCodec.Decode(frame, decoded).ShouldBe(messages.Length);
        for (var i = 0; i < messages.Length; i++)
        {
            var expected = messages[i];
            var actual = decoded[i];
            actual.Id.ShouldBe(expected.Id);
            actual.Topic.ShouldBe(expected.Topic);
            actual.Key.ShouldBe(expected.Key);
            actual.Body.ShouldBe(expected.Body);
            actual.Headers.ShouldBe(expected.Headers.ToJson());
            actual.Partition.ShouldBe(expected.Partition);
            actual.ProducerKey.ShouldBe(expected.ProducerKey);
            actual.CreatedAt.ShouldBe(CreatedAt);
            actual.CreatedAt.Kind.ShouldBe(DateTimeKind.Utc);
        }
    }

    [Fact]
    public void Encode_CreatedAtWithSubMicrosecondTicks_TruncatesToMicroseconds()
    {
        var frame = ObxFrameEncoder.Encode([new OutboxMessage { Id = 1, Topic = "t" }], CreatedAt.AddTicks(7));

        var decoded = new List<ServiceMessage>();
        WalOutboxFrameCodec.Decode(frame, decoded);

        decoded.ShouldHaveSingleItem().CreatedAt.ShouldBe(CreatedAt);
    }

    [Fact]
    public void Encode_NonUtcCreatedAt_ThrowsArgumentException()
    {
        OutboxMessage[] messages = [new() { Id = 1, Topic = "t" }];

        Should.Throw<ArgumentException>(
            () => ObxFrameEncoder.Encode(messages, DateTime.SpecifyKind(CreatedAt, DateTimeKind.Local)));
        Should.Throw<ArgumentException>(
            () => ObxFrameEncoder.Encode(messages, DateTime.SpecifyKind(CreatedAt, DateTimeKind.Unspecified)));
    }

    [Fact]
    public void Encode_EmptyNullOrNullElementMessages_Throws()
    {
        Should.Throw<ArgumentException>(() => ObxFrameEncoder.Encode([], CreatedAt));
        Should.Throw<ArgumentNullException>(() => ObxFrameEncoder.Encode(null!, CreatedAt));

        OutboxMessage[] withNull = [new() { Id = 1, Topic = "t" }, null!];
        Should.Throw<ArgumentException>(() => ObxFrameEncoder.Encode(withNull, CreatedAt));
    }

    private static ServiceMessage ToServiceMessage(OutboxMessage message) =>
        new()
        {
            Id = message.Id,
            Topic = message.Topic,
            Key = message.Key,
            Body = message.Body,
            Headers = message.Headers.ToJson(),
            Partition = message.Partition,
            ProducerKey = message.ProducerKey,
            CreatedAt = CreatedAt,
        };

    private sealed class FrameReader(byte[] frame)
    {
        private int _offset;

        public int Remaining => frame.Length - _offset;

        public byte[] Bytes(int count)
        {
            var result = frame.AsSpan(_offset, count).ToArray();
            _offset += count;
            return result;
        }

        public byte Byte() => frame[_offset++];

        public int Int32()
        {
            var result = BinaryPrimitives.ReadInt32BigEndian(frame.AsSpan(_offset, 4));
            _offset += 4;
            return result;
        }

        public long Int64()
        {
            var result = BinaryPrimitives.ReadInt64BigEndian(frame.AsSpan(_offset, 8));
            _offset += 8;
            return result;
        }

        public byte[] LengthPrefixed() => Bytes(Int32());
    }
}
