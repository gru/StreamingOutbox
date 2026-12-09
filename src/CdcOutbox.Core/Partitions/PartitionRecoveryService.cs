using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Processing;
using CdcOutbox.Core.Redundancy;
using CdcOutbox.Core.Replication;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using NpgsqlTypes;

namespace CdcOutbox.Core.Partitions;

/// <summary>
/// Автоматическое восстановление доставки 24/7 при потере/инвалидации слота, смене кластера или timeline PostgreSQL:
/// пересоздаёт failover-слот (<c>LSN_A</c>), снимает согласованный снапшот страховочных партиций
/// (<c>REPEATABLE READ</c>, <c>LSN_B &gt;= LSN_A</c>) по точной нижней границе незапечатанных/недоставленных партиций
/// из <c>outbox.partition_registry</c>, досылает события в Kafka keyset-пачками и фиксирует новый checkpoint (<c>LSN_A</c>).
/// </summary>
public sealed class PartitionRecoveryService(
    IOptions<PartitionOptions> partitionOptions,
    OutboxPublisher publisher,
    CheckpointStore checkpointStore,
    ReplicationProgress progress,
    OutboxMetrics metrics,
    ILogger<PartitionRecoveryService> logger)
{
    private const ulong RecoveryMarkerLsn = 1UL;

    private readonly PartitionOptions _options = partitionOptions.Value;

    /// <summary>
    /// Выполнить полное автоматическое восстановление (или первичную инициализацию) без потери данных (at-least-once)
    /// под сессионным advisory lock закреплённого соединения к primary.
    /// </summary>
    /// <param name="session">Закреплённое соединение к primary PostgreSQL, удерживающее advisory lock слота.</param>
    /// <param name="previousState">Последнее состояние checkpoint из Kafka; null, если checkpoint отсутствовал.</param>
    /// <param name="reason">Причина запуска восстановления для журнала.</param>
    /// <param name="keepExistingHealthySlot">Не пересоздавать живой неинвалидированный слот (холодный старт без checkpoint при существующем слоте).</param>
    /// <param name="isColdStart">Признак первичной инициализации без checkpoint (при пустой таблице не инкрементирует счётчик аварий).</param>
    /// <param name="cancellationToken">Токен остановки.</param>
    /// <returns>Количество восстановленных и опубликованных сообщений.</returns>
    public async Task<long> RecoverAsync(
        OutboxSlotProvisioner.PinnedPrimarySession session,
        CheckpointState? previousState,
        string reason,
        bool keepExistingHealthySlot,
        bool isColdStart,
        CancellationToken cancellationToken)
    {
        var currentSystemIdentifier = session.SystemIdentifier;
        var currentTimeline = session.Timeline;
        if (isColdStart)
        {
            logger.LogInformation(
                "Первичная инициализация страховочных партиций и слота. Причина: {Reason}. " +
                "system_identifier={SystemIdentifier}, timeline={Timeline}.",
                reason,
                currentSystemIdentifier,
                currentTimeline);
        }
        else
        {
            logger.LogWarning(
                "Запуск 24/7 авто-восстановления из страховочных партиций. Причина: {Reason}. " +
                "Предыдущий checkpoint: LSN={PreviousLsn}, system_identifier={PreviousSystemIdentifier}, timeline={PreviousTimeline}.",
                reason,
                previousState is { } prev ? LsnText.Format(prev.Lsn) : "<отсутствует>",
                previousState?.SystemIdentifier,
                previousState?.Timeline);
        }

        // Подтверждаем fencing через Kafka ПОД сессионным pg_advisory_lock и ДО любых операций со слотом:
        // - устаревший лидер получит ProducerFenced и не снесёт слот нового лидера;
        // - всегда фиксируем маркер 0/1 (а previousState держим в памяти для расчёта min(hour_start)):
        //   даже после PITR с тем же system_identifier (где прошлый checkpoint C > нового слота A)
        //   падение посреди дочитки гарантированно перезапустит recovery (A > 0/1), а не примет A < C за норму.
        await SaveCheckpointWithFencingAsync(
            new CheckpointState(RecoveryMarkerLsn, currentSystemIdentifier, currentTimeline),
            "Подтверждение лидерства перед авто-восстановлением отклонено: сработал fencing продюсера — лидерство потеряно.",
            cancellationToken);

        ulong slotStartLsn;
        if (keepExistingHealthySlot && await session.GetConfirmedFlushAsync(cancellationToken) is { } existingFlushLsn)
        {
            slotStartLsn = existingFlushLsn;
        }
        else
        {
            await session.DropSlotIfExistsAsync(cancellationToken);
            slotStartLsn = await session.CreateFailoverSlotAndReturnLsnAsync(cancellationToken);
        }

        var (recoveredCount, minHourStartUtc, snapshotLsnText) = await ReplaySnapshotAsync(
            session,
            previousState,
            cancellationToken);

        // Защита от гонки, инвалидации слота (max_slot_wal_keep_size) и обрыва соединения во время долгой дочитки:
        // на том же соединении под advisory lock проверяем primary, валидность слота и confirmed_flush <= LSN_A.
        await session.EnsurePrimaryAsync(cancellationToken);
        var verifiedSlot = await session.FindSlotAsync(cancellationToken);
        var verifiedFlush = await session.GetConfirmedFlushAsync(cancellationToken);
        if (verifiedSlot is null ||
            verifiedSlot.IsInvalidated ||
            verifiedFlush is not { } currentFlush ||
            currentFlush > slotStartLsn)
        {
            throw new InvalidOperationException(
                $"Слот стал невалидным или изменил позицию во время авто-восстановления " +
                $"(ожидалось валидный слот <= {LsnText.Format(slotStartLsn)}, " +
                $"wal_status={verifiedSlot?.WalStatus ?? "<отсутствует>"}, " +
                $"invalidation_reason={verifiedSlot?.InvalidationReason ?? "<нет>"}, " +
                $"confirmed_flush={(verifiedFlush is { } actual ? LsnText.Format(actual) : "<пусто>")}) — " +
                "повторный цикл восстановления.");
        }

        await SaveCheckpointWithFencingAsync(
            new CheckpointState(slotStartLsn, currentSystemIdentifier, currentTimeline),
            "Фиксация checkpoint после авто-восстановления отклонена: сработал fencing продюсера — лидерство потеряно.",
            cancellationToken);

        progress.SetInitialCheckpointedPosition(slotStartLsn);

        if (isColdStart && recoveredCount == 0)
        {
            logger.LogInformation(
                "Первичная инициализация завершена: страховочная таблица пуста, зафиксирован стартовый checkpoint {SlotStartLsn} " +
                "(LSN_B={SnapshotLsn}, system_identifier={SystemIdentifier}, timeline={Timeline}). Переход на обычный поток WAL.",
                LsnText.Format(slotStartLsn),
                snapshotLsnText,
                currentSystemIdentifier,
                currentTimeline);
        }
        else
        {
            metrics.RegisterPartitionAutoRecovery();
            if (recoveredCount > 0)
            {
                metrics.RegisterPartitionRecoveredMessages(recoveredCount);
            }

            logger.LogWarning(
                "Авто-восстановление из страховочных партиций завершено: восстановлено {RecoveredCount} сообщений, " +
                "LSN_A (слот/checkpoint)={SlotStartLsn}, LSN_B (снапшот)={SnapshotLsn}, нижняя граница партиций={MinHourStartUtc:O}, " +
                "system_identifier={SystemIdentifier}, timeline={Timeline}. Переход на обычный поток WAL.",
                recoveredCount,
                LsnText.Format(slotStartLsn),
                snapshotLsnText,
                minHourStartUtc,
                currentSystemIdentifier,
                currentTimeline);
        }

        return recoveredCount;
    }

    private async Task SaveCheckpointWithFencingAsync(
        CheckpointState state,
        string fencedMessage,
        CancellationToken cancellationToken)
    {
        try
        {
            await checkpointStore.SaveTransactionAsync(state, cancellationToken);
        }
        catch (Exception exception) when (Fencing.IsFenced(exception))
        {
            throw new LeadershipLostException(fencedMessage, exception);
        }
    }

    private async Task<(long RecoveredCount, DateTime? MinHourStartUtc, string SnapshotLsnText)> ReplaySnapshotAsync(
        OutboxSlotProvisioner.PinnedPrimarySession session,
        CheckpointState? previousState,
        CancellationToken cancellationToken)
    {
        // Снапшот REPEATABLE READ открывается прямо на закреплённом соединении PinnedPrimarySession:
        // соединение с pg_advisory_lock остаётся активным на всём протяжении дочитки (нет разрыва прокси по idle timeout)
        // и гарантированно работает на том же primary-бэкенде с тем же system_identifier и timeline.
        await using var transaction = await session.BeginRepeatableReadTransactionAsync(cancellationToken);
        await using (var readOnlyCmd = session.CreateCommand(
            "SET TRANSACTION READ ONLY; SET LOCAL idle_in_transaction_session_timeout = 0",
            transaction))
        {
            await readOnlyCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        string snapshotLsnText;
        await using (var lsnCmd = session.CreateCommand("SELECT pg_current_wal_lsn()::text", transaction))
        {
            snapshotLsnText = (await lsnCmd.ExecuteScalarAsync(cancellationToken))?.ToString() ?? string.Empty;
        }

        // Точная нижняя граница по реестру партиций (без эвристик по часам):
        // отсекаем запечатанные партиции по previousState.Lsn ТОЛЬКО при совпадении и system_identifier, и WAL timeline.
        DateTime? minHourStartUtc = null;
        if (previousState is { Lsn: > 0 } prev &&
            prev.SystemIdentifier == session.SystemIdentifier &&
            prev.Timeline == session.Timeline)
        {
            await using var boundCmd = session.CreateCommand(
                "SELECT min(hour_start) FROM outbox.partition_registry " +
                "WHERE sealed_lsn IS NULL " +
                "   OR sealed_timeline IS NULL " +
                "   OR sealed_timeline <> $2 " +
                "   OR sealed_lsn > $1::pg_lsn",
                transaction);
            boundCmd.Parameters.Add(new() { Value = LsnText.Format(prev.Lsn) });
            boundCmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = session.Timeline, NpgsqlDbType = NpgsqlDbType.Integer });
            var minResult = await boundCmd.ExecuteScalarAsync(cancellationToken);
            if (minResult is DateTime minHour)
            {
                minHourStartUtc = minHour.ToUniversalTime();
            }
        }

        var batchSize = _options.RecoveryBatchSize;
        var batch = new List<OutboxMessage>(batchSize);
        long recoveredCount = 0;
        DateTime? cursorCreatedAt = null;
        long cursorId = 0;

        // Keyset-пагинация внутри одного REPEATABLE READ снапшота:
        // курсор БД закрывается до коммита пачки в Kafka (нет обрыва по 30-секундному таймауту Npgsql).
        while (true)
        {
            batch.Clear();
            await ReadBatchPageAsync(
                session,
                transaction,
                minHourStartUtc,
                cursorCreatedAt,
                cursorId,
                batchSize,
                batch,
                cancellationToken);

            if (batch.Count == 0)
            {
                break;
            }

            await publisher.PublishRecoveryBatchAsync(batch, cancellationToken);
            recoveredCount += batch.Count;

            if (batch.Count < batchSize)
            {
                break;
            }

            var last = batch[^1];
            cursorCreatedAt = last.CreatedAt;
            cursorId = last.Id;
        }

        await transaction.CommitAsync(cancellationToken);
        return (recoveredCount, minHourStartUtc, snapshotLsnText);
    }

    private static async Task ReadBatchPageAsync(
        OutboxSlotProvisioner.PinnedPrimarySession session,
        NpgsqlTransaction transaction,
        DateTime? minHourStartUtc,
        DateTime? cursorCreatedAt,
        long cursorId,
        int batchSize,
        List<OutboxMessage> destination,
        CancellationToken cancellationToken)
    {
        NpgsqlCommand command;
        if (cursorCreatedAt is { } lastCreatedAt)
        {
            // Предикат created_at >= $1 сохраняет partition pruning вместе с индексным сканом PK (created_at, id).
            command = session.CreateCommand(
                "SELECT id, topic, key, body, headers, partition, producer_key, created_at " +
                "FROM outbox.messages_partitioned " +
                "WHERE created_at >= $1 AND (created_at, id) > ($1, $2) " +
                "ORDER BY created_at, id LIMIT $3",
                transaction);
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = lastCreatedAt, NpgsqlDbType = NpgsqlDbType.TimestampTz });
            command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = cursorId, NpgsqlDbType = NpgsqlDbType.Bigint });
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = batchSize, NpgsqlDbType = NpgsqlDbType.Integer });
        }
        else if (minHourStartUtc is { } minStart)
        {
            command = session.CreateCommand(
                "SELECT id, topic, key, body, headers, partition, producer_key, created_at " +
                "FROM outbox.messages_partitioned " +
                "WHERE created_at >= $1 " +
                "ORDER BY created_at, id LIMIT $2",
                transaction);
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = minStart, NpgsqlDbType = NpgsqlDbType.TimestampTz });
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = batchSize, NpgsqlDbType = NpgsqlDbType.Integer });
        }
        else
        {
            command = session.CreateCommand(
                "SELECT id, topic, key, body, headers, partition, producer_key, created_at " +
                "FROM outbox.messages_partitioned " +
                "ORDER BY created_at, id LIMIT $1",
                transaction);
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = batchSize, NpgsqlDbType = NpgsqlDbType.Integer });
        }

        await using (command)
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                destination.Add(new OutboxMessage
                {
                    Id = reader.GetInt64(0),
                    Topic = reader.GetString(1),
                    Key = reader.GetFieldValue<byte[]>(2),
                    Body = reader.GetFieldValue<byte[]>(3),
                    Headers = reader.GetString(4),
                    Partition = reader.IsDBNull(5) ? null : reader.GetInt32(5),
                    ProducerKey = reader.IsDBNull(6) ? null : reader.GetString(6),
                    CreatedAt = reader.GetDateTime(7).ToUniversalTime(),
                });
            }
        }
    }
}
