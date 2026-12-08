namespace CdcOutbox.Core.Replication;

/// <summary>
/// Доступ к каталогу слотов и состоянию узла PostgreSQL.
/// </summary>
public interface IOutboxSlotCatalog
{
    /// <summary>
    /// Возвращает запись слота из каталога pg_replication_slots.
    /// </summary>
    /// <param name="cancellationToken">Токен остановки.</param>
    /// <returns>Запись слота; null, если слот отсутствует.</returns>
    Task<SlotCatalogEntry?> FindSlotAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Проверяет, находится ли узел PostgreSQL в режиме recovery (standby).
    /// </summary>
    /// <param name="cancellationToken">Токен остановки.</param>
    /// <returns>true, если сервер в recovery (pg_is_in_recovery() = true).</returns>
    Task<bool> IsInRecoveryAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Возвращает уникальный идентификатор кластера PostgreSQL (pg_control_system().system_identifier).
    /// </summary>
    /// <param name="cancellationToken">Токен остановки.</param>
    /// <returns>Идентификатор кластера.</returns>
    Task<long> GetSystemIdentifierAsync(CancellationToken cancellationToken);
}
