namespace CdcOutbox.Core.Partitions;

/// <summary>
/// Клиент обслуживания страховочных часовых партиций через SECURITY DEFINER-функции PostgreSQL.
/// </summary>
public interface IPartitionRegistryClient
{
    /// <summary>
    /// Гарантировать наличие текущей и будущих часовых партиций на заданный горизонт.
    /// </summary>
    /// <param name="precreateHours">Горизонт предсоздания будущих партиций, ч.</param>
    /// <param name="cancellationToken">Токен остановки.</param>
    /// <returns>Количество созданных партиций и текущее число готовых будущих партиций.</returns>
    Task<PartitionEnsureResult> EnsurePartitionsAsync(int precreateHours, CancellationToken cancellationToken);

    /// <summary>
    /// Запечатать закрытые часовые партиции: захватить ACCESS EXCLUSIVE на дочернюю партицию,
    /// повесить ограничение <c>CHECK (false) NOT VALID</c> и зафиксировать <c>sealed_lsn</c>.
    /// </summary>
    /// <param name="sealGraceMinutes">Буфер после закрытия часа, мин.</param>
    /// <param name="cancellationToken">Токен остановки.</param>
    /// <returns>Количество запечатанных партиций.</returns>
    Task<int> SealClosedPartitionsAsync(int sealGraceMinutes, CancellationToken cancellationToken);

    /// <summary>
    /// Удалить запечатанные партиции, чей <c>sealed_lsn</c> гарантированно подтверждён в checkpoint,
    /// с атомарной сверкой <c>system_identifier</c> и WAL <c>timeline</c> кластера на том же соединении.
    /// </summary>
    /// <param name="checkpointLsn">Подтверждённая позиция checkpoint в Kafka.</param>
    /// <param name="expectedSystemIdentifier">Ожидаемый <c>system_identifier</c> primary PostgreSQL.</param>
    /// <param name="expectedTimeline">Ожидаемый WAL <c>timeline</c> primary PostgreSQL.</param>
    /// <param name="retentionHours">Минимальный срок хранения после закрытия часа, ч.</param>
    /// <param name="cancellationToken">Токен остановки.</param>
    /// <returns>Количество удалённых партиций.</returns>
    Task<int> DropDeliveredPartitionsAsync(
        ulong checkpointLsn,
        long expectedSystemIdentifier,
        int expectedTimeline,
        int retentionHours,
        CancellationToken cancellationToken);
}
