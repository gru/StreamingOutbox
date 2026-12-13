namespace CdcOutbox.Core.Kafka;

/// <summary>
/// Транзакционный продюсер непригоден: срок лидерства перезапускается со свежим продюсером.
/// </summary>
public sealed class ProducerRecoveryRequiredException : Exception
{
    /// <summary>
    /// Создать исключение непригодности продюсера.
    /// </summary>
    /// <param name="message">Причина непригодности.</param>
    /// <param name="producerError">Ошибка клиента, оставившая продюсера в неизвестном состоянии.</param>
    /// <param name="transactionError">Сбой транзакции, после которого не завершился откат; null, если отказало открытие транзакции.</param>
    public ProducerRecoveryRequiredException(string message, Exception producerError, Exception? transactionError = null)
        : base(message, producerError)
    {
        TransactionError = transactionError;
    }

    /// <summary>
    /// Сбой транзакции, после которого не завершился откат; null, если отказало открытие транзакции.
    /// </summary>
    public Exception? TransactionError { get; }
}
