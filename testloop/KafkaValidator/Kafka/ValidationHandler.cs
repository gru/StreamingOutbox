using Confluent.Kafka;
using KafkaValidator.Metrics;
using KafkaValidator.Validation;

namespace KafkaValidator.Kafka;

/// <summary>
/// Обработка каждой записи topic: разбор body → счётчики реестра по body.runId.
/// Полная логика вердикта — в VerdictComputer (чистая, unit-тесты); handler
/// максимально тонкий: потребление никогда не падает (битая запись — счётчик
/// parse_errors, не сбой консюмера).
/// </summary>
public sealed class ValidationHandler(RunRegistry registry, KafkaValidatorMetrics metrics)
{
    private readonly Dictionary<TopicPartition, long> _countedThrough = new();

    /// <summary>
    /// Одна запись topic: разбор body → счётчики реестра по body.runId.
    /// Никогда не бросает исключений — битая запись учитывается parse_errors.
    /// </summary>
    public void Handle(ConsumeResult<byte[], byte[]> result)
    {
        var position = result.TopicPartitionOffset;
        if (_countedThrough.TryGetValue(position.TopicPartition, out var countedThrough)
            && position.Offset.Value <= countedThrough)
        {
            return;
        }

        _countedThrough[position.TopicPartition] = position.Offset.Value;
        metrics.RecordsConsumed.Inc();

        if (OutboxMessageBody.TryParse(result.Message.Value, out var consumed) is false || consumed is null)
        {
            metrics.AddParseError("malformed");
            registry.RecordParseError();
            return;
        }

        if (consumed.RunId is null)
        {
            // валидное тело без runId (ручная запись в outbox) — в прогоны не
            // попадает, но в общем счётчике потребления учтён
            metrics.AddSkipped("no_run_id");
        }

        registry.Record(consumed, DateTimeOffset.UtcNow);
        // gauge по реестру (реестр — источник правды, prometheus-net gauge push-based)
        metrics.ObserveRunsSeen(registry.RunsSeen);
    }
}
