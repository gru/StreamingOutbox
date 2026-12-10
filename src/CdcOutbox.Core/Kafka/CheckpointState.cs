namespace CdcOutbox.Core.Kafka;

/// <summary>
/// Состояние контрольной точки слота в топике cdc-checkpoints:
/// подтверждённая позиция WAL, идентификатор кластера PostgreSQL и ветка WAL (timeline)
/// (для 24/7 авто-восстановления из страховочных партиций).
/// </summary>
/// <param name="Lsn">Подтверждённая позиция WAL.</param>
/// <param name="SystemIdentifier">Идентификатор кластера PostgreSQL (<c>pg_control_system.system_identifier</c>).</param>
/// <param name="Timeline">Идентификатор ветки WAL (timeline) primary PostgreSQL.</param>
public sealed record CheckpointState(
    ulong Lsn,
    long SystemIdentifier,
    int Timeline);
