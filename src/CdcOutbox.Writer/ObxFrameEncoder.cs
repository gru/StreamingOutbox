using System.Buffers.Binary;
using System.Text;

namespace CdcOutbox.Writer;

/// <summary>
/// Упаковщик сообщений в бинарный кадр OBX v1 (big-endian) для записи в WAL.
/// </summary>
public static class ObxFrameEncoder
{
    /// <summary>
    /// Версия формата кадра OBX.
    /// </summary>
    public const byte FormatVersion = 1;

    private const byte Magic0 = (byte)'O';
    private const byte Magic1 = (byte)'B';
    private const byte Magic2 = (byte)'X';
    private const byte FlagHasPartition = 1 << 0;
    private const byte FlagHasProducerKey = 1 << 1;
    private const int HeaderBytes = 8;
    private const int LengthBytes = 4;
    private const int MessageFixedBytes = 8 + 8 + 1;
    private const long TicksPerMicrosecond = 10;

    /// <summary>
    /// Закодировать сообщения в бинарный кадр OBX v1.
    /// </summary>
    /// <param name="messages">Непустой список сообщений.</param>
    /// <param name="createdAt">Метка времени кадра, UTC.</param>
    /// <returns>Байты кадра OBX v1.</returns>
    public static byte[] Encode(IReadOnlyList<OutboxMessage> messages, DateTime createdAt)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            throw new ArgumentException("Кадр OBX не может быть пустым.", nameof(messages));
        }

        if (createdAt.Kind != DateTimeKind.Utc)
        {
            throw new ArgumentException("Метка времени кадра OBX должна быть в UTC.", nameof(createdAt));
        }

        var createdAtUnixMicros = ToUnixMicroseconds(createdAt);
        var buffer = new byte[HeaderBytes + Measure(messages)];
        var span = buffer.AsSpan();

        WriteByte(ref span, Magic0);
        WriteByte(ref span, Magic1);
        WriteByte(ref span, Magic2);
        WriteByte(ref span, FormatVersion);
        WriteInt32(ref span, messages.Count);
        for (var i = 0; i < messages.Count; i++)
        {
            WriteMessage(ref span, messages[i]!, createdAtUnixMicros);
        }

        if (!span.IsEmpty)
        {
            throw new InvalidOperationException("Размер кадра OBX рассчитан неверно.");
        }

        return buffer;
    }

    private static long ToUnixMicroseconds(DateTime utc)
    {
        var unixTicks = utc.Ticks - DateTime.UnixEpoch.Ticks;
        return (unixTicks - (unixTicks % TicksPerMicrosecond)) / TicksPerMicrosecond;
    }

    private static int Measure(IReadOnlyList<OutboxMessage> messages)
    {
        var total = 0;
        for (var i = 0; i < messages.Count; i++)
        {
            var message = messages[i] ?? throw new ArgumentException("Сообщение кадра OBX не задано.", nameof(messages));
            total += MessageFixedBytes
                + (message.Partition.HasValue ? sizeof(int) : 0)
                + LengthBytes + Encoding.UTF8.GetByteCount(message.Topic)
                + LengthBytes + message.Key.Length
                + LengthBytes + message.Body.Length
                + LengthBytes + Encoding.UTF8.GetByteCount(message.Headers.ToJson())
                + (message.ProducerKey is null ? 0 : LengthBytes + Encoding.UTF8.GetByteCount(message.ProducerKey));
        }

        return total;
    }

    private static void WriteMessage(ref Span<byte> span, OutboxMessage message, long createdAtUnixMicros)
    {
        WriteInt64(ref span, message.Id);
        WriteInt64(ref span, createdAtUnixMicros);

        byte flags = 0;
        if (message.Partition.HasValue)
        {
            flags |= FlagHasPartition;
        }

        if (message.ProducerKey is not null)
        {
            flags |= FlagHasProducerKey;
        }

        WriteByte(ref span, flags);

        if (message.Partition is { } partition)
        {
            WriteInt32(ref span, partition);
        }

        WriteUtf8(ref span, message.Topic);
        WriteBytes(ref span, message.Key);
        WriteBytes(ref span, message.Body);
        WriteUtf8(ref span, message.Headers.ToJson());

        if (message.ProducerKey is not null)
        {
            WriteUtf8(ref span, message.ProducerKey);
        }
    }

    private static void WriteInt64(ref Span<byte> span, long value)
    {
        BinaryPrimitives.WriteInt64BigEndian(span, value);
        span = span[sizeof(long)..];
    }

    private static void WriteInt32(ref Span<byte> span, int value)
    {
        BinaryPrimitives.WriteInt32BigEndian(span, value);
        span = span[sizeof(int)..];
    }

    private static void WriteByte(ref Span<byte> span, byte value)
    {
        span[0] = value;
        span = span[1..];
    }

    private static void WriteUtf8(ref Span<byte> span, string value)
    {
        WriteInt32(ref span, Encoding.UTF8.GetByteCount(value));
        span = span[Encoding.UTF8.GetBytes(value, span)..];
    }

    private static void WriteBytes(ref Span<byte> span, ReadOnlySpan<byte> value)
    {
        WriteInt32(ref span, value.Length);
        value.CopyTo(span);
        span = span[value.Length..];
    }
}
