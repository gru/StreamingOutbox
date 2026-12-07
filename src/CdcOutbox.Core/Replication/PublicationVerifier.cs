using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Processing;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace CdcOutbox.Core.Replication;

/// <summary>
/// Проверяет существование publication.
/// </summary>
public sealed class PublicationVerifier(
    IOptions<PostgresOptions> postgres,
    IOptions<ReplicationOptions> replication,
    ILogger<PublicationVerifier> logger)
{
    private readonly PostgresOptions _postgres = postgres.Value;
    private readonly ReplicationOptions _replication = replication.Value;

    /// <summary>
    /// Проверяет существование publication по каталогу; отсутствие — исключение.
    /// </summary>
    /// <param name="cancellationToken">Токен остановки.</param>
    public async Task VerifyAsync(CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(_postgres.ConnectionString);
        await connection.OpenAsync(cancellationToken);

        var exists = await ReadExistsAsync(connection, _replication.PublicationName, cancellationToken);
        var issue = FindPublicationIssue(exists, _replication.PublicationName);
        if (issue is not null)
        {
            throw new StartupCheckException(issue);
        }

        logger.LogInformation("Publication '{PublicationName}' существует.", _replication.PublicationName);
    }

    /// <summary>
    /// Возвращает описание проблемы, если publication не существует.
    /// </summary>
    /// <param name="exists">Признак наличия publication в каталоге.</param>
    /// <param name="publicationName">Ожидаемое имя publication.</param>
    /// <returns>Описание проблемы; null, если publication пригодна.</returns>
    public static string? FindPublicationIssue(bool exists, string publicationName) =>
        exists
            ? null
            : $"Publication '{publicationName}' не найдена: создай пустую publication (CREATE PUBLICATION {publicationName}).";

    private static async Task<bool> ReadExistsAsync(
        NpgsqlConnection connection,
        string publicationName,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            "SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)",
            connection);
        command.Parameters.Add(new() { Value = publicationName });

        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }
}
