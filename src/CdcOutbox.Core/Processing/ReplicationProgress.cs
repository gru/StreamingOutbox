namespace CdcOutbox.Core.Processing;

/// <summary>
/// Состояние конвейера доставки.
/// </summary>
public sealed class ReplicationProgress
{
    private readonly SemaphoreSlim _deliverySignal = new(0);
    private readonly SemaphoreSlim _checkpointSignal = new(0);
    private long _readPosition;
    private long _deliveredPosition;
    private long _checkpointedPosition;
    private long _initialCheckpointedPosition;
    private long _lastCheckpointUtcTicks;
    private long _systemIdentifier;
    private int _hasSystemIdentifier;
    private int _timeline;
    private int _hasTimeline;

    /// <summary>
    /// Прочитанная позиция WAL.
    /// </summary>
    public ulong ReadPosition => (ulong)Interlocked.Read(ref _readPosition);

    /// <summary>
    /// Позиция WAL, до которой все сообщения доставлены в Kafka.
    /// </summary>
    public ulong DeliveredPosition => (ulong)Interlocked.Read(ref _deliveredPosition);

    /// <summary>
    /// Позиция последнего подтверждённо сохранённого checkpoint в текущем сроке лидерства.
    /// </summary>
    public ulong CheckpointedPosition => (ulong)Interlocked.Read(ref _checkpointedPosition);

    /// <summary>
    /// Подтверждённый checkpoint, действующий для удаления доставленных страховочных партиций:
    /// как только в текущем сроке сохранён живой checkpoint, используется только он.
    /// </summary>
    public ulong ConfirmedCheckpointForMaintenance =>
        CheckpointedPosition is > 0UL and var live
            ? live
            : (ulong)Interlocked.Read(ref _initialCheckpointedPosition);

    /// <summary>
    /// Момент последнего подтверждённо сохранённого checkpoint; null, если сохранений не было.
    /// </summary>
    public DateTime? LastCheckpointAtUtc =>
        Interlocked.Read(ref _lastCheckpointUtcTicks) is var ticks && ticks != 0
            ? new DateTime(ticks, DateTimeKind.Utc)
            : null;

    /// <summary>
    /// Идентификатор кластера PostgreSQL (<c>pg_control_system.system_identifier</c>) текущего срока лидерства.
    /// </summary>
    public long? SystemIdentifier =>
        Volatile.Read(ref _hasSystemIdentifier) != 0
            ? Interlocked.Read(ref _systemIdentifier)
            : null;

    /// <summary>
    /// Идентификатор ветки WAL (timeline) primary PostgreSQL текущего срока лидерства.
    /// </summary>
    public int? Timeline =>
        Volatile.Read(ref _hasTimeline) != 0
            ? Volatile.Read(ref _timeline)
            : null;

    /// <summary>
    /// Зафиксировать прочитанную позицию WAL.
    /// </summary>
    /// <param name="lsn">Позиция WAL.</param>
    public void MarkRead(ulong lsn) => MoveForward(ref _readPosition, lsn);

    /// <summary>
    /// Зафиксировать позицию доставки.
    /// </summary>
    /// <param name="lsn">Позиция, до которой всё доставлено.</param>
    public void MarkDelivered(ulong lsn)
    {
        MoveForward(ref _deliveredPosition, lsn);
        _deliverySignal.Release();
    }

    /// <summary>
    /// Зафиксировать стартовую подтверждённую позицию checkpoint текущего кластера для обслуживания партиций
    /// (не затрагивает сигналы подтверждения слота и <see cref="CheckpointedPosition"/>).
    /// </summary>
    /// <param name="lsn">Подтверждённый LSN.</param>
    public void SetInitialCheckpointedPosition(ulong lsn) =>
        MoveForward(ref _initialCheckpointedPosition, lsn);

    /// <summary>
    /// Зафиксировать идентификатор кластера PostgreSQL для сохранения в checkpoint и сверки перед удалением партиций.
    /// </summary>
    /// <param name="systemIdentifier">Значение <c>pg_control_system.system_identifier</c>.</param>
    public void SetSystemIdentifier(long systemIdentifier)
    {
        Interlocked.Exchange(ref _systemIdentifier, systemIdentifier);
        Volatile.Write(ref _hasSystemIdentifier, 1);
    }

    /// <summary>
    /// Зафиксировать WAL <c>timeline</c> primary PostgreSQL для сохранения в checkpoint и сверки перед удалением партиций.
    /// </summary>
    /// <param name="timeline">Идентификатор ветки WAL (timeline).</param>
    public void SetTimeline(int timeline)
    {
        Volatile.Write(ref _timeline, timeline);
        Volatile.Write(ref _hasTimeline, 1);
    }

    /// <summary>
    /// Зафиксировать подтверждённо сохранённый checkpoint.
    /// </summary>
    /// <param name="lsn">Сохранённая позиция.</param>
    /// <param name="checkpointedAtUtc">Момент сохранения.</param>
    public void MarkCheckpointed(ulong lsn, DateTime checkpointedAtUtc)
    {
        MoveForward(ref _checkpointedPosition, lsn);
        MoveForward(ref _lastCheckpointUtcTicks, checkpointedAtUtc.ToUniversalTime().Ticks);
        _checkpointSignal.Release();
    }

    /// <summary>
    /// Дождаться продвижения водяного знака доставки (true) или таймаута (false).
    /// </summary>
    /// <param name="timeout">Ожидание.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    /// <returns>true, если сигнал получен; false по таймауту.</returns>
    public async Task<bool> WaitForDeliveryAsync(TimeSpan timeout, CancellationToken cancellationToken) =>
        await _deliverySignal.WaitAsync(timeout, cancellationToken);

    /// <summary>
    /// Дождаться нового сохранённого checkpoint (true) или таймаута (false).
    /// </summary>
    /// <param name="timeout">Ожидание.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    /// <returns>true, если сигнал получен; false по таймауту.</returns>
    public async Task<bool> WaitForCheckpointAsync(TimeSpan timeout, CancellationToken cancellationToken) =>
        await _checkpointSignal.WaitAsync(timeout, cancellationToken);

    private static void MoveForward(ref long target, ulong value)
    {
        var desired = unchecked((long)value);
        while (true)
        {
            var current = Interlocked.Read(ref target);
            if (current >= desired || Interlocked.CompareExchange(ref target, desired, current) == current)
            {
                return;
            }
        }
    }

    private static void MoveForward(ref long target, long value)
    {
        while (true)
        {
            var current = Interlocked.Read(ref target);
            if (current >= value || Interlocked.CompareExchange(ref target, value, current) == current)
            {
                return;
            }
        }
    }
}
