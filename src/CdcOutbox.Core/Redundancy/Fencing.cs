using Confluent.Kafka;

namespace CdcOutbox.Core.Redundancy;

/// <summary>
/// Распознавание fencing-ошибок продюсера — сигнал потери лидерства, а не сбой доставки.
/// </summary>
internal static class Fencing
{
    /// <summary>
    /// Проверить, является ли исключение fencing-ошибкой продюсера.
    /// </summary>
    /// <param name="exception">Исключение операций продюсера.</param>
    /// <returns>true, если продюсер заблокирован fencing.</returns>
    internal static bool IsFenced(Exception exception) => exception switch
    {
        // Local_Fenced — код клиента; остальные — брокерские коды fencing
        KafkaException kafkaException => kafkaException.Error.Code
            is ErrorCode.Local_Fenced
            or ErrorCode.ProducerFenced
            or ErrorCode.InvalidProducerEpoch
            or ErrorCode.InvalidProducerIdMapping,
        _ => false,
    };
}
