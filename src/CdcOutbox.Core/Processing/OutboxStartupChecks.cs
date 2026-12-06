using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Metrics;
using CdcOutbox.Core.Replication;
using Microsoft.Extensions.Logging;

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
    OutboxMetrics metrics,
    ILogger<OutboxStartupChecks> logger) : IOutboxStartupChecks
{
    /// <summary>
    /// Прогнать стартовые проверки.
    /// </summary>
    /// <param name="cancellationToken">Токен остановки.</param>
    /// <returns>Задача проверок.</returns>
    public async Task RunAllAsync(CancellationToken cancellationToken)
    {
        checkpointTopicVerifier.Verify();
        await ReconcileCheckpointWithSlotAsync(cancellationToken);
        await slotProvisioner.EnsureAsync(cancellationToken);
        await publicationVerifier.VerifyAsync(cancellationToken);
    }

    private async Task ReconcileCheckpointWithSlotAsync(CancellationToken cancellationToken)
    {
        var checkpoint = checkpointStore.ReadLatest(cancellationToken);
        var slot = await slotProvisioner.FindSlotAsync(cancellationToken);
        if (checkpoint is not { } saved)
        {
            return;
        }

        var diff = await slotProvisioner.GetConfirmedFlushDiffAsync(saved, cancellationToken);
        var issue = CheckpointReconciler.FindIssue(slot is not null, diff, saved);
        if (issue is not null)
        {
            throw new StartupCheckException(issue);
        }

        if (diff < 0)
        {
            logger.LogWarning(
                "Checkpoint {CheckpointLsn} опережает confirmed_flush слота на {DiffBytes} байт — продолжение с позиции слота.",
                LsnText.Format(saved),
                -diff.Value);
        }
        else if (diff == 0)
        {
            logger.LogInformation(
                "Checkpoint {CheckpointLsn} согласован с confirmed_flush слота — продолжение с позиции слота.",
                LsnText.Format(saved));
        }
        else
        {
            // позиция слота принимается как checkpoint до начала чтения: окно между
            // позициями нечитаемо, пропуск фиксируется durably
            var flush = await slotProvisioner.GetConfirmedFlushAsync(cancellationToken);
            if (flush is not { } slotLsn)
            {
                throw new StartupCheckException(
                    "Слот исчез при согласовании — confirmed_flush недоступен для принятия позиции слота как checkpoint.");
            }

            await checkpointStore.SaveTransactionAsync(slotLsn, cancellationToken);
            metrics.RegisterCheckpointSkip();
            logger.LogWarning(
                "Checkpoint {CheckpointLsn} позади confirmed_flush слота на {DiffBytes} байт — позиция слота {FlushLsn} " +
                "принята как checkpoint до начала чтения; события в окне между позициями пропускаются, их доставка " +
                "недоказуема (состояние недостижимо штатной работой сервиса — проверь внешние действия со слотом).",
                LsnText.Format(saved),
                diff,
                LsnText.Format(slotLsn));
        }
    }
}
