namespace CdcOutbox.Writer;

/// <summary>
/// Сообщение outbox для отправки.
/// </summary>
public sealed class OutboxMessage
{
    /// <summary>
    /// Идентификатор сообщения: присваивается базой данных или отправителем.
    /// </summary>
    public long Id { get; init; }

    /// <summary>
    /// Топик назначения.
    /// </summary>
    public required string Topic { get; init; }

    /// <summary>
    /// Ключ сообщения.
    /// </summary>
    public byte[] Key { get; init; } = [];

    /// <summary>
    /// Тело сообщения.
    /// </summary>
    public byte[] Body { get; init; } = [];

    /// <summary>
    /// Заголовки сообщения.
    /// </summary>
    public OutboxHeaders Headers { get; init; } = OutboxHeaders.Empty;

    /// <summary>
    /// Номер партиции топика; null — партицию выбирает Kafka.
    /// </summary>
    public int? Partition { get; init; }

    /// <summary>
    /// Ключ продюсера.
    /// </summary>
    public string? ProducerKey { get; init; }
}
