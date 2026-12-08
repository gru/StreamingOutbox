namespace CdcOutbox.Core.Replication;

/// <summary>
/// Категория сбоя чтения слота логической репликации.
/// </summary>
internal enum ReadingIssueKind
{
    /// <summary>
    /// Временная ошибка: имеет смысл повторить подключение после паузы.
    /// </summary>
    Retryable,

    /// <summary>
    /// Слот отсутствует на сервере (SQLSTATE 42704).
    /// </summary>
    SlotMissing,

    /// <summary>
    /// Слот инвалидирован сервером: WAL утерян, чтение невозможно.
    /// </summary>
    SlotInvalidated,
}
