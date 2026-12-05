namespace Writer.Configuration;

/// <summary>
/// Режим записи батчей в PostgreSQL.
/// </summary>
public enum WriterWriteMode
{
    /// <summary>
    /// Штатный режим стенда: INSERT + DELETE одной транзакцией в outbox.messages.
    /// </summary>
    InsertDelete = 0,

    /// <summary>
    /// Безтабличный режим: упаковка батча в кадр OBX v1 и запись напрямую в WAL (outbox.emit_frame).
    /// </summary>
    WalEmit = 1,
}
