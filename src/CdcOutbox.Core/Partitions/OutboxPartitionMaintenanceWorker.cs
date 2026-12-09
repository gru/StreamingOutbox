using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Processing;
using CdcOutbox.Core.Replication;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace CdcOutbox.Core.Partitions;

/// <summary>
/// Фоновый цикл обслуживания страховочных часовых партиций на активном лидере:
/// предсоздание будущих партиций, удаление доставленных запечатанных партиций по подтверждённому checkpoint
/// и физическая пломбировка закрытых часов.
/// </summary>
public sealed class OutboxPartitionMaintenanceWorker(
    IPartitionRegistryClient registryClient,
    IOutboxSlotCatalog slotCatalog,
    ReplicationProgress progress,
    IOptions<PartitionOptions> partitionOptions,
    TimeProvider timeProvider,
    OutboxMetrics metrics,
    ILogger<OutboxPartitionMaintenanceWorker> logger)
{
    /// <summary>
    /// Потолок удаляемых партиций за один цикл обслуживания (каждая — в отдельной короткой транзакции с LIMIT 1).
    /// Превышает 24 партиции/сутки, поэтому хвост гарантированно разгребается при любом MaintenanceIntervalMinutes до 1440.
    /// </summary>
    internal const int MaxDropsPerCycle = 48;

    private readonly PartitionOptions _options = partitionOptions.Value;
    private readonly TimeSpan _interval = TimeSpan.FromMinutes(partitionOptions.Value.MaintenanceIntervalMinutes);

    /// <summary>
    /// Запустить периодическое обслуживание партиций на время срока лидерства.
    /// </summary>
    /// <param name="stoppingToken">Токен остановки срока лидерства.</param>
    /// <returns>Задача фонового обслуживания.</returns>
    public async Task RunAsync(CancellationToken stoppingToken)
    {
        if (!_options.Enabled)
        {
            return;
        }

        await RunCycleAsync(stoppingToken);

        using var timer = new PeriodicTimer(_interval, timeProvider);
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                await RunCycleAsync(stoppingToken);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // штатная остановка срока лидерства
        }
    }

    /// <summary>
    /// Выполнить один цикл обслуживания: предсоздание, безопасное удаление доставленных партиций и пломбировка.
    /// Ошибки обслуживания логируются и не прерывают доставку сообщений.
    /// </summary>
    /// <param name="cancellationToken">Токен остановки.</param>
    /// <returns>Задача цикла обслуживания.</returns>
    public async Task RunCycleAsync(CancellationToken cancellationToken)
    {
        if (!_options.Enabled)
        {
            return;
        }

        try
        {
            if (await slotCatalog.IsInRecoveryAsync(cancellationToken))
            {
                logger.LogDebug("Обслуживание страховочных партиций пропущено: узел PostgreSQL находится в режиме recovery.");
                return;
            }

            var ensure = await registryClient.EnsurePartitionsAsync(_options.PrecreateHours, cancellationToken);
            metrics.SetFuturePartitionsCount(ensure.FuturePartitionsCount);
            if (ensure.CreatedCount > 0)
            {
                metrics.RegisterPartitionsCreated(ensure.CreatedCount);
                logger.LogInformation(
                    "Предсоздано {CreatedCount} страховочных часовых партиций (готово будущих: {FutureCount}).",
                    ensure.CreatedCount,
                    ensure.FuturePartitionsCount);
            }

            var checkpointLsn = progress.ConfirmedCheckpointForMaintenance;
            if (checkpointLsn > 0UL &&
                progress.SystemIdentifier is { } expectedSystemIdentifier &&
                progress.Timeline is { } expectedTimeline)
            {
                var totalDropped = 0;
                for (var attempt = 0; attempt < MaxDropsPerCycle; attempt++)
                {
                    var dropped = await registryClient.DropDeliveredPartitionsAsync(
                        checkpointLsn,
                        expectedSystemIdentifier,
                        expectedTimeline,
                        _options.RetentionHours,
                        cancellationToken);
                    if (dropped <= 0)
                    {
                        break;
                    }

                    totalDropped += dropped;
                }

                if (totalDropped > 0)
                {
                    metrics.RegisterPartitionsDropped(totalDropped);
                    logger.LogInformation(
                        "Удалено {DroppedCount} доставленных страховочных партиций (checkpoint={CheckpointLsn}).",
                        totalDropped,
                        LsnText.Format(checkpointLsn));
                }
            }
            else
            {
                logger.LogDebug("Удаление страховочных партиций отложено: ещё нет подтверждённого checkpoint, system_identifier или timeline.");
            }

            var sealedCount = await registryClient.SealClosedPartitionsAsync(_options.SealGraceMinutes, cancellationToken);
            if (sealedCount > 0)
            {
                logger.LogInformation("Физически запечатано {SealedCount} закрытых страховочных партиций.", sealedCount);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            metrics.RegisterError();
            logger.LogError(
                exception,
                "Ошибка цикла обслуживания страховочных партиций — доставка сообщений продолжается.");
        }
    }
}
