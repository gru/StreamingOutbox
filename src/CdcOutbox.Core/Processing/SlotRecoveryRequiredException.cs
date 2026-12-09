namespace CdcOutbox.Core.Processing;

/// <summary>
/// Сигнал координатору лидерства о потере или инвалидации слота репликации:
/// текущий срок доставки останавливается и перезапускается через стартовые проверки
/// для автоматического восстановления из страховочных часовых партиций.
/// </summary>
public sealed class SlotRecoveryRequiredException : Exception
{
    /// <summary>
    /// Создать исключение требования авто-восстановления слота.
    /// </summary>
    /// <param name="message">Причина запуска восстановления.</param>
    /// <param name="innerException">Исходное исключение чтения слота.</param>
    public SlotRecoveryRequiredException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}
