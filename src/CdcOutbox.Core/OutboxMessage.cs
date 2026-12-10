namespace CdcOutbox.Core;

/// <summary>
/// Outbox-сообщение.
/// </summary>
public class OutboxMessage
{
    /// <summary>
    /// Идентификатор сообщения.
    /// </summary>
    public long Id { get; init; }

    /// <summary>
    /// Название топика, в котором будет опубликовано сообщение.
    /// </summary>
    public string Topic { get; init; } = null!;

    /// <summary>
    /// Ключ сообщения.
    /// </summary>
    public byte[] Key { get; init; } = null!;

    /// <summary>
    /// Тело сообщения.
    /// </summary>
    public byte[] Body { get; init; } = null!;

    /// <summary>
    /// Заголовки сообщения.
    /// </summary>
    public string Headers { get; init; } = null!;

    /// <summary>
    /// Номер партиции, в которой будет опубликовано сообщение.
    /// </summary>
    public int? Partition { get; init; }

    /// <summary>
    /// Ключ producer-а.
    /// На основе значения данного свойства определяется
    /// producer (кластер) для публикации сообщения,
    /// сохраненного в outbox.
    /// </summary>
    public string? ProducerKey { get; init; }

    /// <summary>
    /// Дата и время сохранения сообщения в outbox.
    /// </summary>
    public DateTime CreatedAt { get; internal init; }

    /// <summary>
    /// LSN конца транзакции, в которую вошло сообщение (TransactionEndLsn).
    /// Проставляется только последнему сообщению транзакции: позицию слота
    /// безопасно подтверждать лишь после доставки всей транзакции.
    /// </summary>
    public ulong? TransactionEndLsn { get; internal set; }

    /// <summary>
    /// Признак heartbeat-сообщения.
    /// </summary>
    public bool IsHeartbeat { get; internal init; }

    /// <summary>
    /// Признак маркера позиции.
    /// </summary>
    internal bool IsPositionMarker { get; set; }

    /// <summary>
    /// Сообщение продвигает позицию checkpoint и не публикуется в Kafka (heartbeat или маркер позиции).
    /// </summary>
    internal bool CarriesPositionOnly => IsHeartbeat || IsPositionMarker;

    /// <summary>
    /// Маркер позиции.
    /// </summary>
    /// <returns>Сообщение с признаком маркера позиции.</returns>
    internal static OutboxMessage CreatePositionMarker() => new()
    {
        IsPositionMarker = true,
        Topic = string.Empty,
        Key = [],
        Body = [],
        Headers = "{}",
    };
}
