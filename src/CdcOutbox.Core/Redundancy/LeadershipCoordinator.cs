using System.Diagnostics;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Processing;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace CdcOutbox.Core.Redundancy;

/// <summary>
/// Управление периодом лидерства Active-Passive: запуск и graceful остановка
/// доставки по назначению/отзыву партиций контрольной группы; восстановимые
/// ошибки запуска — повторы с backoff, терминальный сбой — <see cref="Fatal"/>
/// (остановка хоста).
/// </summary>
public sealed class LeadershipCoordinator(
    IServiceScopeFactory scopeFactory,
    IOptions<ProcessorOptions> processorOptions,
    IOptions<KafkaOptions> kafkaOptions,
    OutboxMetrics metrics,
    ILogger<LeadershipCoordinator> logger)
{
    private static readonly TimeSpan InitTimeout = TimeSpan.FromSeconds(60);

    private readonly TimeSpan _retryDelay = TimeSpan.FromSeconds(processorOptions.Value.RetryDelaySeconds);
    private readonly TimeSpan _maxRetryDelay = TimeSpan.FromSeconds(processorOptions.Value.MaxRetryDelaySeconds);
    private readonly TimeSpan _stableSessionInterval = TimeSpan.FromSeconds(processorOptions.Value.BackoffResetSessionSeconds);
    private readonly RetryBackoff _recoveryBackoff = new(
        TimeSpan.FromSeconds(processorOptions.Value.RetryDelaySeconds),
        TimeSpan.FromSeconds(processorOptions.Value.MaxRetryDelaySeconds));
    private readonly int _transactionTimeoutMs = OutboxProducerConfig.BuildTransactionTimeoutMs(kafkaOptions.Value);
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly TaskCompletionSource _fatal = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private AsyncServiceScope? _termScope;
    private CancellationTokenSource? _termCts;
    private CancellationTokenSource? _grantCts;
    private Task? _deliveryTask;
    private IReadOnlyList<TopicPartition>? _assignedPartitions;
    private CancellationToken _stoppingToken;
    private long _termStartedTicks;
    private int _consecutiveRecoveryRestarts;

    /// <summary>
    /// Сбой, который должен остановить хост.
    /// </summary>
    public Task Fatal => _fatal.Task;

    /// <summary>
    /// Является ли этот экземпляр лидером.
    /// </summary>
    public bool IsLeading { get; private set; }

    /// <summary>
    /// Запросить лидерство по назначенным партициям контрольной группы.
    /// </summary>
    /// <param name="partitions">Назначенные партиции checkpoint-топика.</param>
    /// <param name="stoppingToken">Токен остановки хоста.</param>
    public void HandlePartitionsAssigned(IReadOnlyList<TopicPartition> partitions, CancellationToken stoppingToken)
    {
        if (partitions.Count == 0 || IsLeading)
        {
            return;
        }

        _stoppingToken = stoppingToken;
        Volatile.Write(ref _assignedPartitions, partitions);
        Interlocked.Exchange(ref _consecutiveRecoveryRestarts, 0);
        CancelGrantAttempts();
        _ = GrantAsync(partitions, stoppingToken);
    }

    /// <summary>
    /// Остановить доставку при отзыве или потере партиций.
    /// </summary>
    public void HandlePartitionsRevoked()
    {
        Volatile.Write(ref _assignedPartitions, null);
        CancelGrantAttempts();
        try
        {
            StopTermAsync().GetAwaiter().GetResult();
        }
        catch (Exception exception)
        {
            logger.LogError(exception, "Остановка доставки при отзыве партиций не удалась.");
        }
    }

    /// <summary>
    /// Остановить доставку лидера; в standby — no-op.
    /// </summary>
    /// <returns>Задача остановки.</returns>
    public Task StopTermAsync() => StopTermAsync(expectedDelivery: null);

    private async Task StopTermAsync(Task? expectedDelivery)
    {
        await _gate.WaitAsync();
        try
        {
            if (expectedDelivery is not null && !ReferenceEquals(_deliveryTask, expectedDelivery))
            {
                return;
            }

            await StopTermCoreAsync();
        }
        finally
        {
            _gate.Release();
        }
    }

    private async Task GrantAsync(
        IReadOnlyList<TopicPartition> partitions,
        CancellationToken stoppingToken,
        bool countFailover = true,
        TimeSpan initialDelay = default)
    {
        // получение и остановка лидерства взаимоисключающие
        await _gate.WaitAsync(stoppingToken);

        try
        {
            if (IsLeading || Volatile.Read(ref _assignedPartitions) is null)
            {
                return;
            }

            if (countFailover)
            {
                metrics.RegisterFailover();
                _recoveryBackoff.Reset();
            }

            logger.LogInformation(
                "Получено лидерство (партиции {Partitions} контрольной группы на checkpoint-топике): инициализация транзакционного продюсера — fencing предыдущей эпохи.",
                string.Join(", ", partitions));

            using var grantCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);

            _grantCts = grantCts;

            var backoff = new RetryBackoff(_retryDelay, _maxRetryDelay);

            try
            {
                if (initialDelay > TimeSpan.Zero)
                {
                    logger.LogWarning(
                        "Повторный перезапуск авто-восстановления через {DelaySeconds} с.",
                        initialDelay.TotalSeconds);
                    try
                    {
                        await Task.Delay(initialDelay, grantCts.Token);
                    }
                    catch (OperationCanceledException)
                    {
                        return;
                    }
                }

                while (true)
                {
                    AsyncServiceScope? startedScope = null;
                    try
                    {
                        startedScope = scopeFactory.CreateAsyncScope();

                        InitScopedProducer(startedScope.Value);

                        await RunStartupChecksAsync(startedScope.Value, grantCts.Token);

                        _termCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
                        var processor = startedScope.Value.ServiceProvider.GetRequiredService<OutboxProcessor>();
                        _termStartedTicks = Stopwatch.GetTimestamp();
                        _deliveryTask = processor.RunAsync(_termCts.Token);
                        IsLeading = true;
                        _termScope = startedScope;
                        startedScope = null;
                        metrics.SetActive(true);
                        logger.LogInformation("Лидерство получено: стартовые проверки пройдены, доставка активна.");
                        _ = SuperviseDeliveryAsync(_deliveryTask);
                        return;
                    }
                    catch (StartupCheckException exception)
                    {
                        await DisposeScopeAsync(startedScope);
                        logger.LogCritical(
                            exception,
                            "Запуск доставки не удался. Хост завершается — повторные попытки бессмысленны без вмешательства.");
                        _fatal.TrySetException(exception);
                        return;
                    }
                    catch (LeadershipLostException exception)
                    {
                        await DisposeScopeAsync(startedScope);
                        logger.LogError(
                            exception,
                            "Запуск доставки заблокирован fencing (параллельный лидер этой эпохи) — возвращаюсь в standby.");
                        return;
                    }
                    catch (OperationCanceledException)
                    {
                        // остановка хоста или отзыв партиций во время запуска — не ошибка
                        await DisposeScopeAsync(startedScope);
                        return;
                    }
                    catch (Exception exception)
                    {
                        // восстановимая ошибка
                        await DisposeScopeAsync(startedScope);
                        metrics.RegisterError();
                        // нижняя граница 1мс — защита от «горячего» цикла
                        // при нулевой задержке конфига (пауза обязана уступить поток)
                        var delay = TimeSpan.FromMilliseconds(Math.Max(backoff.NextDelay().TotalMilliseconds, 1));
                        logger.LogError(
                            exception,
                            "Запуск доставки прерван: повтор через {DelaySeconds} с.",
                            delay.TotalSeconds);
                        try
                        {
                            await Task.Delay(delay, grantCts.Token);
                        }
                        catch (OperationCanceledException)
                        {
                            // запуск доставки отменён
                            return;
                        }
                    }
                }
            }
            finally
            {
                if (ReferenceEquals(_grantCts, grantCts))
                {
                    _grantCts = null;
                }
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    private void InitScopedProducer(AsyncServiceScope scope)
    {
        var producer = scope.ServiceProvider.GetRequiredService<IProducer<byte[], byte[]>>();
        try
        {
            producer.InitTransactions(InitTimeout);
        }
        catch (KafkaException exception) when (Fencing.IsFenced(exception))
        {
            throw new LeadershipLostException(
                "Инициализация продюсера заблокирована fencing — параллельный лидер этой эпохи.",
                exception);
        }
        catch (KafkaException exception) when (exception.Error.Code == ErrorCode.InvalidTransactionTimeout)
        {
            throw new StartupCheckException(
                $"Транзакционный продюсер не работает в этом окружении: transaction.timeout.ms сервиса ({_transactionTimeoutMs}) " +
                "превышает transaction.max.timeout.ms брокера. " +
                $"Поднимите transaction.max.timeout.ms окружения минимум до {_transactionTimeoutMs} или снизьте CdcOutbox:Kafka:DeliveryTimeoutMs.",
                exception);
        }
    }

    private static async Task RunStartupChecksAsync(AsyncServiceScope scope, CancellationToken cancellationToken)
    {
        var checks = scope.ServiceProvider.GetRequiredService<IOutboxStartupChecks>();
        await checks.RunAllAsync(cancellationToken);
    }

    private async Task SuperviseDeliveryAsync(Task delivery)
    {
        try
        {
            await delivery;
        }
        catch (OperationCanceledException)
        {
            // штатное завершение доставки (отзыв партиций/остановка хоста)
        }
        catch (LeadershipLostException exception)
        {
            logger.LogError(
                exception,
                "Сработал fencing продюсера — перезапускаю срок лидерства со свежим продюсером, пока партиция контрольной группы удерживается.");
            await RestartTermAsync(delivery);
        }
        catch (SlotRecoveryRequiredException exception)
        {
            logger.LogWarning(
                exception,
                "Обнаружена потеря, инвалидация слота или смена ветки кластера — перезапускаю срок лидерства для сверки и авто-восстановления.");
            await RestartTermAsync(delivery);
        }
        catch (ProducerRecoveryRequiredException exception)
        {
            logger.LogWarning(
                exception,
                "Транзакционный продюсер непригоден (незавершённый откат или отказ открытия транзакции без fencing) — перезапускаю срок лидерства со свежим продюсером.");
            await RestartTermAsync(delivery);
        }
        catch (Exception exception)
        {
            // терминальная ошибка доставки
            _fatal.TrySetException(exception);
        }
    }

    private async Task RestartTermAsync(Task delivery)
    {
        var termDuration = Stopwatch.GetElapsedTime(_termStartedTicks);
        await StopTermAsync(delivery);
        var partitions = Volatile.Read(ref _assignedPartitions);
        if (partitions is { Count: > 0 } && !_stoppingToken.IsCancellationRequested)
        {
            TimeSpan restartDelay;
            if (termDuration >= _stableSessionInterval)
            {
                _recoveryBackoff.Reset();
                Interlocked.Exchange(ref _consecutiveRecoveryRestarts, 1);
                restartDelay = TimeSpan.Zero;
            }
            else
            {
                var consecutive = Interlocked.Increment(ref _consecutiveRecoveryRestarts);
                restartDelay = consecutive == 1
                    ? TimeSpan.Zero
                    : TimeSpan.FromMilliseconds(Math.Max(_recoveryBackoff.NextDelay().TotalMilliseconds, 1));
            }

            _ = GrantAsync(partitions, _stoppingToken, countFailover: false, initialDelay: restartDelay);
        }
    }

    private void CancelGrantAttempts()
    {
        try
        {
            // Прервать повторные попытки запуска доставки, если они идут.
            _grantCts?.Cancel();
        }
        catch (ObjectDisposedException)
        {
            // попытки уже завершились
        }
    }

    private async Task StopTermCoreAsync()
    {
        if (!IsLeading)
        {
            return;
        }

        IsLeading = false;
        metrics.SetActive(false);
        logger.LogInformation("Лидерство потеряно: останавливаю доставку.");
        if (_termCts is { } termCts)
        {
            await termCts.CancelAsync();
        }

        if (_deliveryTask is { } deliveryTask)
        {
            try
            {
                await deliveryTask;
            }
            catch (LeadershipLostException)
            {
                // финальное сохранение уже невозможно: неподтверждённый прогресс
                // доставит перезапущенный срок или новый лидер
            }
            catch (SlotRecoveryRequiredException)
            {
                // остановка срока ради перезапуска через авто-восстановление из партиций
            }
            catch (ProducerRecoveryRequiredException)
            {
                // срок и так останавливается: продюсер пересоздастся следующим сроком
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception exception)
            {
                logger.LogWarning(exception, "Цикл доставки завершился с ошибкой при остановке.");
            }
        }

        _deliveryTask = null;
        if (_termCts is { } expiredCts)
        {
            expiredCts.Dispose();
            _termCts = null;
        }

        // скоуп на период лидерства: позиции/публикатор/процессор освобождаются при его завершении
        await DisposeScopeAsync(_termScope);
        _termScope = null;
    }

    private static async Task DisposeScopeAsync(AsyncServiceScope? scope)
    {
        if (scope is { } active)
        {
            await active.DisposeAsync();
        }
    }
}
