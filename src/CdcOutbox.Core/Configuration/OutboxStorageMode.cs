namespace CdcOutbox.Core.Configuration;

/// <summary>
/// Режим источника событий outbox.
/// </summary>
public enum OutboxStorageMode
{
    /// <summary>
    /// Штатный табличный режим (существующая таблица outbox).
    /// </summary>
    Table = 0,

    /// <summary>
    /// Безтабличный режим: доставка сообщений напрямую из WAL
    /// (pg_logical_emit_message + pgoutput messages=true).
    /// </summary>
    WalMessages = 1,
}
