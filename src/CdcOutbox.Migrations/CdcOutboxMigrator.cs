using DbUp;
using DbUp.Engine;
using DbUp.Engine.Output;

namespace CdcOutbox.Migrations;

/// <summary>
/// Применяет миграции объектов БД outbox-сервиса.
/// </summary>
public static class CdcOutboxMigrator
{
    /// <summary>
    /// Имя переменной скриптов с именем publication.
    /// </summary>
    public const string PublicationVariable = "publication";

    /// <summary>
    /// Имя publication по умолчанию.
    /// </summary>
    public const string DefaultPublicationName = "outbox_wal_publication";

    /// <summary>
    /// Применяет к БД неприменённые миграции и возвращает результат.
    /// </summary>
    /// <param name="connectionString">Строка подключения к БД outbox от имени владельца объектов.</param>
    /// <param name="publicationName">Имя publication; по умолчанию <see cref="DefaultPublicationName"/>.</param>
    /// <param name="log">Журнал применения; по умолчанию без вывода.</param>
    /// <returns>Результат применения миграций.</returns>
    public static DatabaseUpgradeResult Upgrade(
        string connectionString,
        string? publicationName = null,
        IUpgradeLog? log = null)
    {
        var builder = DeployChanges.To
            .PostgresqlDatabase(connectionString)
            .WithScriptsEmbeddedInAssembly(typeof(CdcOutboxMigrator).Assembly)
            .WithVariable(
                PublicationVariable,
                string.IsNullOrWhiteSpace(publicationName) ? DefaultPublicationName : publicationName)
            .WithTransactionPerScript();

        return (log is null ? builder.LogToNowhere() : builder.LogTo(log))
            .Build()
            .PerformUpgrade();
    }
}
