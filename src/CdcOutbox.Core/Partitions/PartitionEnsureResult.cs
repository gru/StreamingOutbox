namespace CdcOutbox.Core.Partitions;

/// <summary>
/// Результат предсоздания будущих часовых партиций.
/// </summary>
/// <param name="CreatedCount">Количество вновь созданных партиций за вызов.</param>
/// <param name="FuturePartitionsCount">Текущее число готовых будущих часовых партиций.</param>
public sealed record PartitionEnsureResult(int CreatedCount, int FuturePartitionsCount);
