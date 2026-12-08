using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Partitions;
using CdcOutbox.Core.Replication;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace CdcOutbox.Core.Processing;

/// <summary>
/// Стартовые проверки объектов доставки; выполняет только лидер после
/// инициализации продюсера, любая ошибка останавливает хост.
/// </summary>
public sealed class OutboxStartupChecks(
    OutboxSlotProvisioner slotProvisioner,
    PublicationVerifier publicationVerifier,
    CheckpointTopicVerifier checkpointTopicVerifier,
    CheckpointStore checkpointStore,
    ReplicationProgress progress,
    IPartitionRegistryClient partitionRegistry,
    PartitionRecoveryService partitionRecovery,
    IOptions<ReplicationOptions> replicationOptions,
    IOptions<PartitionOptions> partitionOptions,
    OutboxMetrics metrics,
    ILogger<OutboxStartupChecks> logger) : IOutboxStartupChecks
{
    private readonly string _slotName = replicationOptions.Value.SlotName;
    private readonly PartitionOptions _partitions = partitionOptions.Value;

    /// <summary>
    /// Прогнать стартовые проверки.
    /// </summary>
    /// <param name="cancellationToken">Токен остановки.</param>
    /// <returns>Задача проверок.</returns>
    public async Task RunAllAsync(CancellationToken cancellationToken)
    {
        checkpointTopicVerifier.Verify();
        await slotProvisioner.EnsurePrimaryAsync(cancellationToken);
        await publicationVerifier.VerifyAsync(cancellationToken);

        if (_partitions.Enabled)
        {
            await EnsurePartitionsOnStartupAsync(cancellationToken);

            // Сериализуем стартовую сверку, fencing и операции со слотом под сессионным advisory lock
            // на одном закреплённом соединении к primary (исключает гонку зависшего лидера и TOCTOU смены кластера).
            await using var session = await slotProvisioner.OpenPinnedPrimarySessionAsync(
                acquireRecoveryLock: true,
                cancellationToken);
            progress.SetSystemIdentifier(session.SystemIdentifier);
            progress.SetTimeline(session.Timeline);

            var recovered = await ReconcilePartitionModeAsync(session, cancellationToken);
            if (!recovered)
            {
                await session.EnsureSlotAsync(cancellationToken);
            }

            return;
        }

        var (currentSystemIdentifier, currentTimeline) = await slotProvisioner.GetPrimaryIdentityAsync(cancellationToken);
        progress.SetSystemIdentifier(currentSystemIdentifier);
        progress.SetTimeline(currentTimeline);

        await ReconcileWalOnlyModeAsync(currentSystemIdentifier, currentTimeline, cancellationToken);
        await slotProvisioner.EnsureAsync(cancellationToken);
    }

    /// <summary>
    /// Определить, требуется ли при старте 24/7 авто-восстановление из страховочных партиций.
    /// </summary>
    /// <param name="savedState">Последний подтверждённый checkpoint из Kafka; null при первом запуске.</param>
    /// <param name="slot">Текущая запись слота в pg_replication_slots; null, если слот отсутствует.</param>
    /// <param name="currentSystemIdentifier">Текущий system_identifier primary PostgreSQL.</param>
    /// <param name="currentTimeline">Текущий WAL timeline primary PostgreSQL.</param>
    /// <param name="confirmedFlushDiffBytes">Разница confirmed_flush слота и checkpoint, байт; null, если сравнивать не с чем.</param>
    /// <returns>Описание причины запуска восстановления; null, если можно штатно продолжать чтение WAL.</returns>
    public static string? FindRecoveryReason(
        CheckpointState? savedState,
        SlotCatalogEntry? slot,
        long currentSystemIdentifier,
        int currentTimeline,
        long? confirmedFlushDiffBytes)
    {
        if (slot is { IsInvalidated: true })
        {
            return $"Слот инвалидирован сервером (wal_status={slot.WalStatus ?? "<пусто>"}, " +
                   $"invalidation_reason={slot.InvalidationReason ?? "<пусто>"}).";
        }

        if (savedState is null)
        {
            return slot is null
                ? "Отсутствуют слот и сохранённый checkpoint в Kafka — первичное создание слота и сверка страховочных партиций."
                : "Отсутствует сохранённый checkpoint в Kafka при наличии слота — сверка страховочных партиций и фиксация стартового checkpoint.";
        }

        if (savedState.SystemIdentifier is { } savedSystemIdentifier &&
            savedSystemIdentifier != currentSystemIdentifier)
        {
            return $"Изменился system_identifier кластера PostgreSQL " +
                   $"(checkpoint={savedSystemIdentifier}, primary={currentSystemIdentifier}).";
        }

        if (savedState.Timeline is { } savedTimeline &&
            savedTimeline != currentTimeline)
        {
            return $"Изменился WAL timeline primary PostgreSQL " +
                   $"(checkpoint={savedTimeline}, primary={currentTimeline}).";
        }

        if (slot is null)
        {
            return $"Слот отсутствует на primary при наличии подтверждённого checkpoint {LsnText.Format(savedState.Lsn)}.";
        }

        if (confirmedFlushDiffBytes is null)
        {
            return $"У слота пустой confirmed_flush_lsn при наличии подтверждённого checkpoint {LsnText.Format(savedState.Lsn)}.";
        }

        if (confirmedFlushDiffBytes > 0)
        {
            return $"Checkpoint {LsnText.Format(savedState.Lsn)} позади confirmed_flush слота на {confirmedFlushDiffBytes} байт.";
        }

        return null;
    }

    private async Task EnsurePartitionsOnStartupAsync(CancellationToken cancellationToken)
    {
        try
        {
            var ensure = await partitionRegistry.EnsurePartitionsAsync(_partitions.PrecreateHours, cancellationToken);
            metrics.SetFuturePartitionsCount(ensure.FuturePartitionsCount);
            if (ensure.CreatedCount > 0)
            {
                metrics.RegisterPartitionsCreated(ensure.CreatedCount);
                logger.LogInformation(
                    "На старте предсоздано {CreatedCount} страховочных часовых партиций (готово будущих: {FutureCount}).",
                    ensure.CreatedCount,
                    ensure.FuturePartitionsCount);
            }
        }
        catch (PostgresException ex) when (IsMissingPartitionObject(ex.SqlState))
        {
            throw new StartupCheckException(
                "Объекты страховочных часовых партиций в схеме 'outbox' отсутствуют или недоступны " +
                $"(SQLSTATE {ex.SqlState}: {ex.MessageText}). Примени скрипт 05-partition-backup.sql " +
                "или отключи CdcOutbox:Partitions:Enabled=false.",
                ex);
        }
    }

    private async Task<bool> ReconcilePartitionModeAsync(
        OutboxSlotProvisioner.PinnedPrimarySession session,
        CancellationToken cancellationToken)
    {
        var currentSystemIdentifier = session.SystemIdentifier;
        var currentTimeline = session.Timeline;
        var savedState = checkpointStore.ReadLatestState(cancellationToken);
        var slot = await session.FindSlotAsync(cancellationToken);
        if (slot is not null)
        {
            var pluginIssue = OutboxSlotProvisioner.FindExistingSlotIssue(_slotName, slot.Plugin);
            if (pluginIssue is not null)
            {
                throw new StartupCheckException(pluginIssue);
            }
        }

        var canCompareLsn = savedState is not null
            && slot is not null
            && !slot.IsInvalidated
            && (savedState.SystemIdentifier is null || savedState.SystemIdentifier == currentSystemIdentifier)
            && (savedState.Timeline is null || savedState.Timeline == currentTimeline);

        long? diff = canCompareLsn
            ? await session.GetConfirmedFlushDiffAsync(savedState!.Lsn, cancellationToken)
            : null;

        var recoveryReason = FindRecoveryReason(savedState, slot, currentSystemIdentifier, currentTimeline, diff);
        if (recoveryReason is not null)
        {
            var keepExistingHealthySlot = savedState is null && slot is { IsInvalidated: false };
            var isColdStart = savedState is null && slot is not { IsInvalidated: true };
            await partitionRecovery.RecoverAsync(
                session,
                savedState,
                recoveryReason,
                keepExistingHealthySlot,
                isColdStart,
                cancellationToken);
            return true;
        }

        if (savedState is { } healthySaved)
        {
            // Стартовую позицию отдаём в обслуживание партиций только при точном совпадении кластера, timeline и позиции слота:
            // при diff < 0 (нестрогий failover/PITR) или legacy-checkpoint дожидаемся первого живого checkpoint/heartbeat.
            if (healthySaved.SystemIdentifier == currentSystemIdentifier &&
                healthySaved.Timeline == currentTimeline &&
                diff == 0)
            {
                progress.SetInitialCheckpointedPosition(healthySaved.Lsn);
            }

            LogHealthyCheckpointAlignment(healthySaved.Lsn, diff);
        }

        return false;
    }

    private async Task ReconcileWalOnlyModeAsync(
        long currentSystemIdentifier,
        int currentTimeline,
        CancellationToken cancellationToken)
    {
        var savedState = checkpointStore.ReadLatestState(cancellationToken);
        var slot = await slotProvisioner.FindSlotAsync(cancellationToken);
        if (slot is not null)
        {
            var pluginIssue = OutboxSlotProvisioner.FindExistingSlotIssue(_slotName, slot.Plugin);
            if (pluginIssue is not null)
            {
                throw new StartupCheckException(pluginIssue);
            }

            var invalidationIssue = OutboxSlotProvisioner.FindExistingSlotInvalidationIssue(_slotName, slot);
            if (invalidationIssue is not null)
            {
                throw new StartupCheckException(invalidationIssue);
            }
        }

        if (savedState is not { } saved)
        {
            return;
        }

        if ((saved.SystemIdentifier is { } savedSysId && savedSysId != currentSystemIdentifier) ||
            (saved.Timeline is { } savedTl && savedTl != currentTimeline))
        {
            // По контракту WAL-only режима (AGENTS.md «Порядок обновления PostgreSQL») после pg_upgrade
            // или смены timeline перенесённый слот согласуется с checkpoint штатно с предупреждением, без терминальной ошибки.
            logger.LogWarning(
                "Изменилась линия кластера PostgreSQL (checkpoint sysId={SavedSystemIdentifier}, timeline={SavedTimeline}; " +
                "primary sysId={CurrentSystemIdentifier}, timeline={CurrentTimeline}) — продолжаю штатное согласование слота.",
                saved.SystemIdentifier,
                saved.Timeline,
                currentSystemIdentifier,
                currentTimeline);
        }

        long? diff = slot is not null
            ? await slotProvisioner.GetConfirmedFlushDiffAsync(saved.Lsn, cancellationToken)
            : null;

        var issue = CheckpointReconciler.FindIssue(slot is not null, diff, saved.Lsn);
        if (issue is not null)
        {
            throw new StartupCheckException(issue);
        }

        if (diff <= 0)
        {
            LogHealthyCheckpointAlignment(saved.Lsn, diff);
            return;
        }

        // позиция слота принимается как checkpoint до начала чтения: окно между
        // позициями нечитаемо, пропуск фиксируется durably
        var flush = await slotProvisioner.GetConfirmedFlushAsync(cancellationToken);
        if (flush is not { } slotLsn)
        {
            throw new StartupCheckException(
                "Слот исчез при согласовании — confirmed_flush недоступен для принятия позиции слота как checkpoint.");
        }

        await checkpointStore.SaveTransactionAsync(
            new CheckpointState(slotLsn, currentSystemIdentifier, currentTimeline),
            cancellationToken);
        metrics.RegisterCheckpointSkip();
        logger.LogWarning(
            "Checkpoint {CheckpointLsn} позади confirmed_flush слота на {DiffBytes} байт — позиция слота {FlushLsn} " +
            "принята как checkpoint до начала чтения; события в окне между позициями пропускаются, их доставка " +
            "недоказуема (состояние недостижимо штатной работой сервиса — проверь внешние действия со слотом).",
            LsnText.Format(saved.Lsn),
            diff,
            LsnText.Format(slotLsn));
    }

    private void LogHealthyCheckpointAlignment(ulong savedLsn, long? diff)
    {
        if (diff < 0)
        {
            logger.LogWarning(
                "Checkpoint {CheckpointLsn} опережает confirmed_flush слота на {DiffBytes} байт — продолжение с позиции слота.",
                LsnText.Format(savedLsn),
                -diff.Value);
        }
        else if (diff == 0)
        {
            logger.LogInformation(
                "Checkpoint {CheckpointLsn} согласован с confirmed_flush слота — продолжение с позиции слота.",
                LsnText.Format(savedLsn));
        }
    }

    private static bool IsMissingPartitionObject(string? sqlState) =>
        sqlState is PostgresErrorCodes.UndefinedFunction
            or PostgresErrorCodes.UndefinedTable
            or PostgresErrorCodes.InvalidSchemaName
            or PostgresErrorCodes.InsufficientPrivilege;
}
