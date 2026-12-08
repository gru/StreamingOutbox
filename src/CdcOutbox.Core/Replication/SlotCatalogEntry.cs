namespace CdcOutbox.Core.Replication;

/// <summary>
/// Запись слота в каталоге pg_replication_slots.
/// </summary>
/// <param name="Plugin">Плагин слота; null, если в каталоге пусто.</param>
/// <param name="Failover">Флаг failover слота; null, если в каталоге пусто.</param>
/// <param name="WalStatus">Статус WAL слота (<c>reserved</c>, <c>extended</c>, <c>unreserved</c>, <c>lost</c>); null, если в каталоге пусто.</param>
/// <param name="InvalidationReason">Причина инвалидации слота в PostgreSQL 17+; null, если слот валиден.</param>
public sealed record SlotCatalogEntry(
    string? Plugin,
    bool? Failover,
    string? WalStatus = null,
    string? InvalidationReason = null)
{
    /// <summary>
    /// Признак того, что слот инвалидирован сервером и более не может отдавать WAL.
    /// </summary>
    public bool IsInvalidated =>
        !string.IsNullOrEmpty(InvalidationReason) ||
        string.Equals(WalStatus, "lost", StringComparison.OrdinalIgnoreCase);
}
