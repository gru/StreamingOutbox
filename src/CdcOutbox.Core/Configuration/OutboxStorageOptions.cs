using System.ComponentModel.DataAnnotations;

namespace CdcOutbox.Core.Configuration;

/// <summary>
/// Настройки хранилища Outbox.
/// </summary>
public class OutboxStorageOptions
{
    /// <summary>
    /// Путь секции конфигурации.
    /// </summary>
    public const string ConfigurationSection = "CdcOutbox:Storage";

    /// <summary>
    /// Префикс сообщений pg_logical_emit_message, принадлежащих данному outbox-потоку.
    /// </summary>
    [Required(ErrorMessage = "CdcOutbox:Storage:WalMessagePrefix не задан.")]
    public string WalMessagePrefix { get; set; } = "outbox";
}
