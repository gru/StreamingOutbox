using CdcOutbox.Core.Processing;
using Npgsql;
using Shouldly;

namespace CdcOutbox.IntegrationTests;

internal sealed class ThrowawayPgCluster : IAsyncDisposable
{
    private const string Superuser = "postgres";

    private readonly PgServerShell _shell;
    private readonly string _serverConnectionString;

    private ThrowawayPgCluster(
        PgServerShell shell,
        string serverConnectionString,
        int port,
        string rootDirectory)
    {
        _shell = shell;
        _serverConnectionString = serverConnectionString;
        Port = port;
        RootDirectory = rootDirectory;
    }

    public int Port { get; }

    public string RootDirectory { get; }

    public string DataDirectory => $"{RootDirectory}/data";

    public static async Task<ThrowawayPgCluster> InitdbAsync(
        PgServerShell shell,
        string serverConnectionString,
        int port)
    {
        var rootDirectory = $"/tmp/itpg_{Guid.NewGuid():N}";
        await shell.RunAsync(
            $"{PgServerShell.BinDirectory}/initdb -D {rootDirectory}/data -U {Superuser} -A trust --no-sync\n" +
            $"cat >> {rootDirectory}/data/postgresql.conf <<'EOF'\n" +
            $"port = {port}\n" +
            "listen_addresses = '*'\n" +
            "wal_level = logical\n" +
            "max_replication_slots = 16\n" +
            "EOF\n" +
            $"echo \"host all all all trust\" >> {rootDirectory}/data/pg_hba.conf\n");
        return new ThrowawayPgCluster(shell, serverConnectionString, port, rootDirectory);
    }

    public Task<string> RunAsync(string script) => _shell.RunAsync(script);

    public Task PutFileAsync(string remotePath, byte[] content) => _shell.PutFileAsync(remotePath, content);

    public Task StartAsync() => RunAsync(
        $"{PgServerShell.BinDirectory}/pg_ctl -D {DataDirectory} -l {RootDirectory}/server.log -w -t 60 start");

    public Task StopAsync() => RunAsync(
        $"{PgServerShell.BinDirectory}/pg_ctl -D {DataDirectory} -m fast -w -t 60 stop");

    public string ConnectionString(string username, string password)
    {
        var builder = new NpgsqlConnectionStringBuilder(_serverConnectionString)
        {
            Port = Port,
            Username = username,
            Password = password,
        };
        return builder.ConnectionString;
    }

    public Task AdvanceSlotToEndAsync(string slotName) =>
        ExecuteAsync("SELECT pg_replication_slot_advance($1, pg_current_wal_lsn())", slotName);

    public async Task<ClusterIdentity> ReadIdentityAsync()
    {
        var identity = await QueryAsync(
            "SELECT system_identifier, " +
            "('x' || left(pg_catalog.pg_walfile_name(pg_catalog.pg_current_wal_lsn()), 8))::bit(32)::integer " +
            "FROM pg_catalog.pg_control_system()",
            static reader => new ClusterIdentity(reader.GetInt64(0), reader.GetInt32(1)));
        return identity.ShouldHaveSingleItem();
    }

    public async Task ExecuteAsync(string sql, params object?[] values)
    {
        await using var connection = await OpenSuperuserConnectionAsync();
        await using var command = CreateCommand(sql, connection, values);
        await command.ExecuteNonQueryAsync();
    }

    public async Task<IReadOnlyList<T>> QueryAsync<T>(string sql, Func<NpgsqlDataReader, T> map, params object?[] values)
    {
        await using var connection = await OpenSuperuserConnectionAsync();
        await using var command = CreateCommand(sql, connection, values);
        await using var reader = await command.ExecuteReaderAsync();
        var results = new List<T>();
        while (await reader.ReadAsync())
        {
            results.Add(map(reader));
        }

        return results;
    }

    public async ValueTask DisposeAsync()
    {
        var pgCtl = $"{PgServerShell.BinDirectory}/pg_ctl -D {DataDirectory}";
        await RunAsync(
            $"{pgCtl} status >/dev/null 2>&1 && {pgCtl} -m immediate -w -t 60 stop\n" +
            $"rm -rf {RootDirectory}\n");
    }

    private async Task<NpgsqlConnection> OpenSuperuserConnectionAsync()
    {
        var connection = new NpgsqlConnection(ConnectionString(Superuser, string.Empty));
        await connection.OpenAsync();
        return connection;
    }

    private static NpgsqlCommand CreateCommand(string sql, NpgsqlConnection connection, object?[] values)
    {
        var command = new NpgsqlCommand(sql, connection);
        foreach (var value in values)
        {
            command.Parameters.Add(new() { Value = value ?? DBNull.Value });
        }

        return command;
    }
}
