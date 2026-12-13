using System.Diagnostics;
using System.Threading.Channels;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Partitions;
using CdcOutbox.Core.Redundancy;
using CdcOutbox.Core.Replication;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace CdcOutbox.Core.Processing;

/// <summary>
/// Реализует цикл доставки: чтение из слота, сохранение в Kafka и фоновое обслуживание страховочных партиций.
/// </summary>
public sealed class OutboxProcessor(
    IOutboxSlotReader reader,
    OutboxPublisher publisher,
    IOutboxSlotCatalog slotCatalog,
    OutboxPartitionMaintenanceWorker partitionMaintenance,
    IOptions<ProcessorOptions> processorOptions,
    IOptions<PartitionOptions> partitionOptions,
    OutboxMetrics metrics,
    ILogger<OutboxProcessor> logger)
{
    private readonly int _queueCapacity = processorOptions.Value.QueueCapacity;
    private readonly TimeSpan _retryDelay = TimeSpan.FromSeconds(processorOptions.Value.RetryDelaySeconds);
    private readonly TimeSpan _maxRetryDelay = TimeSpan.FromSeconds(processorOptions.Value.MaxRetryDelaySeconds);
    private readonly TimeSpan _stableSessionInterval = TimeSpan.FromSeconds(processorOptions.Value.BackoffResetSessionSeconds);
    private readonly bool _partitionsEnabled = partitionOptions.Value.Enabled;

    /// <summary>
    /// Запустить цикл доставки.
    /// </summary>
    /// <param name="stoppingToken">Токен остановки доставки.</param>
    /// <returns>Задача цикла.</returns>
    public async Task RunAsync(CancellationToken stoppingToken)
    {
        var channel = Channel.CreateBounded<OutboxMessage>(
            new BoundedChannelOptions(_queueCapacity) { SingleWriter = true });

        // публикация: отменяется последней — после дренирования канала
        using var publisherCts = new CancellationTokenSource();
        // чтение и обслуживание партиций: отменяются остановкой доставки или сбоем публикации
        using var faultCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);

        var publishing = publisher.PublishAsync(channel.Reader, publisherCts.Token);
        var maintenance = partitionMaintenance.RunAsync(faultCts.Token);

        _ = CancelReadingOnPublishFailureAsync(publishing, faultCts);

        try
        {
            var backoff = new RetryBackoff(_retryDelay, _maxRetryDelay);
            var session = 0;

            metrics.TouchIteration();

            while (!faultCts.Token.IsCancellationRequested)
            {
                // каждая сессия чтения, кроме первой, — переподключение к слоту
                if (session++ > 0)
                {
                    metrics.RegisterSlotReconnect();
                }

                var sessionStarted = Stopwatch.GetTimestamp();
                Exception? failure = null;
                try
                {
                    // канал живёт дольше сессии: публикация продолжает работать, пока чтение переподключается
                    await reader.ReadAsync(channel.Writer, faultCts.Token);
                }
                catch (OperationCanceledException) when (faultCts.Token.IsCancellationRequested)
                {
                    // отмена (потеря лидерства или сбой публикации) — штатный выход без метрики ошибок
                    break;
                }
                catch (SlotRecoveryRequiredException exception)
                {
                    // смена system_identifier на соединении репликации — немедленный перезапуск срока через OutboxStartupChecks
                    logger.LogWarning(exception, "Требуется перезапуск срока лидерства и сверка/восстановление слота.");
                    throw;
                }
                catch (Exception exception)
                {
                    failure = exception;
                }

                // сессия, прожившая порог стабильности, сбрасывает наращивание паузы
                if (Stopwatch.GetElapsedTime(sessionStarted) >= _stableSessionInterval)
                {
                    backoff.Reset();
                }

                var delay = backoff.NextDelay();
                if (failure is { } error)
                {
                    metrics.RegisterError();

                    await HandleReadingFailureAsync(error, delay, faultCts.Token);
                }

                try
                {
                    await Task.Delay(delay, faultCts.Token);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }
        finally
        {
            await faultCts.CancelAsync();
            await SwallowMaintenanceAsync(maintenance);

            // ридер уже завершил канал при отмене — TryComplete безопасен при любом порядке
            channel.Writer.TryComplete();
            try
            {
                // канал закрыт: публикатор дренирует хвост и сохраняет финальный checkpoint
                await publishing;
            }
            catch (LeadershipLostException)
            {
                // fencing наружу: координатор перезапустит срок со свежим продюсером — без финального сохранения
                throw;
            }
            catch (ProducerRecoveryRequiredException)
            {
                // продюсер непригоден: наружу — координатор перезапустит срок со свежим продюсером
                throw;
            }
            catch (Exception exception)
            {
                logger.LogError(exception, "Цикл публикации завершился с ошибкой.");
            }

            await publisherCts.CancelAsync();
        }
    }

    private async Task HandleReadingFailureAsync(Exception error, TimeSpan delay, CancellationToken cancellationToken)
    {
        var issue = OutboxSlotReader.FindReadingIssue(error);

        if (_partitionsEnabled)
        {
            if (issue.Kind == ReadingIssueKind.SlotInvalidated)
            {
                logger.LogWarning(
                    error,
                    "Обнаружена инвалидация слота: {Issue} Запускаю автоматическое восстановление из страховочных партиций.",
                    issue.Description);
                throw new SlotRecoveryRequiredException($"Слот инвалидирован: {issue.Description}", error);
            }

            if (issue.Kind == ReadingIssueKind.SlotMissing ||
                error is PostgresException { SqlState: PostgresErrorCodes.ObjectNotInPrerequisiteState })
            {
                var confirmedReason = await ConfirmPrimarySlotLossAsync(cancellationToken);
                if (confirmedReason is not null)
                {
                    logger.LogWarning(
                        error,
                        "Потеря слота подтверждена на primary ({Reason}) — запускаю автоматическое восстановление из страховочных партиций.",
                        confirmedReason);
                    throw new SlotRecoveryRequiredException(
                        $"Потеря слота подтверждена на primary ({confirmedReason}).",
                        error);
                }
            }
        }

        if (issue.IsTerminal)
        {
            logger.LogCritical(
                error,
                "Чтение слота остановлено: {Issue} Хост завершается — повторные попытки бессмысленны.",
                issue.Description);

            throw new InvalidOperationException($"Чтение слота остановлено: {issue.Description}", error);
        }

        logger.LogError(
            error,
            "Чтение слота прервано: {Issue} Повтор через {DelaySeconds} с.",
            issue.Description,
            delay.TotalSeconds);
    }

    private async Task<string?> ConfirmPrimarySlotLossAsync(CancellationToken cancellationToken)
    {
        try
        {
            if (await slotCatalog.IsInRecoveryAsync(cancellationToken))
            {
                return null;
            }

            var slot = await slotCatalog.FindSlotAsync(cancellationToken);
            if (slot is null)
            {
                return "слот отсутствует в pg_replication_slots на primary";
            }

            if (slot.IsInvalidated)
            {
                return $"слот инвалидирован в pg_replication_slots (wal_status={slot.WalStatus ?? "<пусто>"}, " +
                       $"invalidation_reason={slot.InvalidationReason ?? "<пусто>"})";
            }

            return null;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception catalogException)
        {
            logger.LogWarning(
                catalogException,
                "Не удалось проверить состояние слота в pg_replication_slots — продолжаю повторные попытки подключения.");
            return null;
        }
    }

    private async Task SwallowMaintenanceAsync(Task maintenance)
    {
        try
        {
            await maintenance;
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception exception)
        {
            logger.LogWarning(exception, "Фоновое обслуживание партиций завершилось с ошибкой при остановке.");
        }
    }

    private static async Task CancelReadingOnPublishFailureAsync(Task publishing, CancellationTokenSource readingCts)
    {
        try
        {
            await publishing;
        }
        catch (Exception)
        {
            // ошибку пробрасывает RunAsync (await publishing в finally) — здесь только отмена чтения
            await readingCts.CancelAsync();
        }
    }
}
