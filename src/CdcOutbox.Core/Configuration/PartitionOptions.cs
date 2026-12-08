using System.ComponentModel.DataAnnotations;

namespace CdcOutbox.Core.Configuration;

/// <summary>
/// Настройки страховочных часовых партиций (<c>outbox.messages_partitioned</c>) и автоматического восстановления 24/7.
/// </summary>
public class PartitionOptions : IValidatableObject
{
    /// <summary>
    /// Путь секции конфигурации.
    /// </summary>
    public const string ConfigurationSection = "CdcOutbox:Partitions";

    /// <summary>
    /// Включить обслуживание часовых страховочных партиций и автоматическое восстановление 24/7
    /// при потере или инвалидации слота репликации (opt-in: включается после применения
    /// <c>05-partition-backup.sql</c> и включения дублирующей записи на стороне писателей).
    /// </summary>
    public bool Enabled { get; set; }

    /// <summary>
    /// Горизонт предсоздания будущих часовых партиций (часы).
    /// </summary>
    [Range(2, 720, ErrorMessage = "CdcOutbox:Partitions:PrecreateHours должен быть в диапазоне 2..720.")]
    public int PrecreateHours { get; set; } = 48;

    /// <summary>
    /// Интервал фонового цикла обслуживания партиций (минуты).
    /// </summary>
    [Range(1, 1440, ErrorMessage = "CdcOutbox:Partitions:MaintenanceIntervalMinutes должен быть в диапазоне 1..1440.")]
    public int MaintenanceIntervalMinutes { get; set; } = 15;

    /// <summary>
    /// Буфер ожидания после закрытия часа перед физической пломбировкой партиции (минуты).
    /// </summary>
    [Range(1, 1440, ErrorMessage = "CdcOutbox:Partitions:SealGraceMinutes должен быть в диапазоне 1..1440.")]
    public int SealGraceMinutes { get; set; } = 5;

    /// <summary>
    /// Минимальное время хранения доставленных и запечатанных партиций после закрытия часа (часы; 0 — удалять сразу после подтверждения checkpoint).
    /// </summary>
    [Range(0, 720, ErrorMessage = "CdcOutbox:Partitions:RetentionHours должен быть в диапазоне 0..720.")]
    public int RetentionHours { get; set; }

    /// <summary>
    /// Размер транзакционной пачки Kafka при дочитке сообщений из страховочных партиций.
    /// </summary>
    [Range(1, 100000, ErrorMessage = "CdcOutbox:Partitions:RecoveryBatchSize должен быть в диапазоне 1..100000.")]
    public int RecoveryBatchSize { get; set; } = 1000;

    /// <inheritdoc />
    public IEnumerable<ValidationResult> Validate(ValidationContext validationContext)
    {
        var minPrecreateHours = (int)Math.Ceiling(MaintenanceIntervalMinutes / 60.0) + 1;
        if (PrecreateHours < minPrecreateHours)
        {
            yield return new ValidationResult(
                $"CdcOutbox:Partitions:PrecreateHours ({PrecreateHours}) должен быть не меньше {minPrecreateHours} " +
                $"при MaintenanceIntervalMinutes={MaintenanceIntervalMinutes} (интервал обслуживания + запас минимум 1 час).",
                [nameof(PrecreateHours), nameof(MaintenanceIntervalMinutes)]);
        }
    }
}
