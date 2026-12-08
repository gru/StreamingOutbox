using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Replication;
using Microsoft.Extensions.Options;
using Npgsql;

namespace CdcOutbox.Core.Partitions;

/// <summary>
/// Вызывает SECURITY DEFINER-функции PostgreSQL (<c>outbox.*</c>) для обслуживания страховочных часовых партиций.
/// Роли <c>sys_replication</c> не требуются права владельца таблиц и прямой DDL;
/// пул соединений отключён (<c>Pooling=false</c>), чтобы вызовы не залипали на старом primary после failover.
/// </summary>
public sealed class PartitionRegistryClient(IOptions<PostgresOptions> postgresOptions) : IPartitionRegistryClient
{
    private readonly string _connectionString = new NpgsqlConnectionStringBuilder(postgresOptions.Value.ConnectionString)
    {
        Pooling = false,
    }.ConnectionString;

    /// <inheritdoc />
    public async Task<PartitionEnsureResult> EnsurePartitionsAsync(int precreateHours, CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken);

        await using var command = new NpgsqlCommand(
            "SELECT created_count, future_count FROM outbox.ensure_partitions($1)",
            connection);
        command.Parameters.Add(new() { Value = precreateHours });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return new PartitionEnsureResult(0, 0);
        }

        return new PartitionEnsureResult(reader.GetInt32(0), reader.GetInt32(1));
    }

    /// <inheritdoc />
    public async Task<int> SealClosedPartitionsAsync(int sealGraceMinutes, CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken);

        await using var command = new NpgsqlCommand("SELECT outbox.seal_closed_partitions($1)", connection);
        command.Parameters.Add(new() { Value = sealGraceMinutes });

        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is null || result is DBNull ? 0 : Convert.ToInt32(result);
    }

    /// <inheritdoc />
    public async Task<int> DropDeliveredPartitionsAsync(
        ulong checkpointLsn,
        long expectedSystemIdentifier,
        int expectedTimeline,
        int retentionHours,
        CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken);

        await using var command = new NpgsqlCommand(
            "SELECT outbox.drop_delivered_partitions($1::pg_lsn, $2, $3, $4)",
            connection);
        command.Parameters.Add(new() { Value = LsnText.Format(checkpointLsn) });
        command.Parameters.Add(new() { Value = expectedSystemIdentifier });
        command.Parameters.Add(new() { Value = expectedTimeline });
        command.Parameters.Add(new() { Value = retentionHours });

        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is null || result is DBNull ? 0 : Convert.ToInt32(result);
    }
}
