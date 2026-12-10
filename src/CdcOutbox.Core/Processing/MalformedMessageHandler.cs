using CdcOutbox.Core.Metrics;
using Microsoft.Extensions.Logging;

namespace CdcOutbox.Core.Processing;

/// <summary>
/// Единая обработка некорректных данных конвейера: ERROR-лог, метрика и пропуск.
/// </summary>
public sealed class MalformedMessageHandler(OutboxMetrics metrics, ILogger<MalformedMessageHandler> logger)
{
    /// <summary>
    /// Зарегистрировать пропуск некорректных данных.
    /// </summary>
    /// <param name="kind">Вид некорректных данных.</param>
    /// <param name="error">Ошибка формата.</param>
    /// <param name="description">Идентификаторы источника для журнала.</param>
    public void Skip(MalformedMessageKind kind, Exception error, string description)
    {
        metrics.RegisterError();
        metrics.RegisterSkippedMessage(kind);
        logger.LogError(error, "Некорректные данные пропущены ({Kind}): {Description}", kind, description);
    }
}
