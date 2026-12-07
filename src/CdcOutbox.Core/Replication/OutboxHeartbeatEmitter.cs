using System.Globalization;
using CdcOutbox.Core.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace CdcOutbox.Core.Replication;

/// <summary>
/// Отправка heartbeat — служебного логического WAL-сообщения, продвигающего позицию слота в простое.
/// </summary>
public sealed class OutboxHeartbeatEmitter(
    IOptions<PostgresOptions> postgresOptions,
    IOptions<ReplicationOptions> replicationOptions,
    IOptions<OutboxStorageOptions> storageOptions,
    IOptions<ProcessorOptions> processorOptions,
    TimeProvider timeProvider,
    ILogger<OutboxHeartbeatEmitter> logger) : IAsyncDisposable
{
    private const string EmitSql = "SELECT pg_logical_emit_message(true, $1, $2)";
    private const long TicksPerMicrosecond = 10;

    private readonly NpgsqlDataSource _dataSource = CreateDataSource(postgresOptions.Value.ConnectionString);
    private readonly string _prefix = Prefix(storageOptions.Value.WalMessagePrefix, replicationOptions.Value.SlotName);
    private readonly int _intervalSeconds = processorOptions.Value.HeartbeatIntervalSeconds;
    private readonly TimeSpan _interval = TimeSpan.FromSeconds(processorOptions.Value.HeartbeatIntervalSeconds);

    /// <summary>
    /// Отправлять heartbeat с интервалом до отмены.
    /// </summary>
    /// <param name="cancellationToken">Токен остановки.</param>
    /// <returns>Задача цикла отправки.</returns>
    public async Task RunAsync(CancellationToken cancellationToken)
    {
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                await Task.Delay(_interval, timeProvider, cancellationToken);
                try
                {
                    await EmitAsync(cancellationToken);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception exception)
                {
                    logger.LogWarning(
                        exception,
                        "Heartbeat не отправлен: повтор через {IntervalSeconds} с.",
                        _intervalSeconds);
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // остановка сессии чтения
        }
    }

    /// <summary>
    /// Освободить источник соединений.
    /// </summary>
    public async ValueTask DisposeAsync() => await _dataSource.DisposeAsync();

    /// <summary>
    /// Префикс heartbeat-сообщений слота.
    /// </summary>
    /// <param name="walMessagePrefix">Префикс логических WAL-сообщений outbox.</param>
    /// <param name="slotName">Имя replication slot.</param>
    /// <returns>Префикс логических WAL-сообщений heartbeat.</returns>
    internal static string Prefix(string walMessagePrefix, string slotName) => $"{walMessagePrefix.Trim()}-heartbeat-{slotName}";

    /// <summary>
    /// Heartbeat-сообщение конвейера: не публикуется в Kafka, продвигает позицию checkpoint.
    /// </summary>
    /// <returns>Сообщение с признаком heartbeat.</returns>
    internal static OutboxMessage CreateMessage() => new()
    {
        IsHeartbeat = true,
        Topic = string.Empty,
        Key = [],
        Body = [],
        Headers = "{}",
    };

    /// <summary>
    /// Отправить один heartbeat.
    /// </summary>
    /// <param name="cancellationToken">Токен остановки.</param>
    /// <returns>Задача отправки.</returns>
    private async Task EmitAsync(CancellationToken cancellationToken)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(EmitSql, connection);
        command.Parameters.Add(new() { Value = _prefix });
        command.Parameters.Add(new() { Value = Content() });
        await command.ExecuteScalarAsync(cancellationToken);
    }

    private static NpgsqlDataSource CreateDataSource(string connectionString)
    {
        var builder = new NpgsqlDataSourceBuilder(connectionString)
        {
            ConnectionStringBuilder =
            {
                // без пула: соединение из пула переживет смену primary и осталось на старом узле, а каждый heartbeat должен идти к текущему primary
                Pooling = false
            }
        };

        return builder.Build();
    }

    private string Content() =>
        (timeProvider.GetUtcNow().UtcTicks / TicksPerMicrosecond).ToString(CultureInfo.InvariantCulture);
}
