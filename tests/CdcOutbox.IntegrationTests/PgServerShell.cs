using System.Text;
using Npgsql;
using Shouldly;

namespace CdcOutbox.IntegrationTests;

internal sealed class PgServerShell : IAsyncDisposable
{
    public const string BinDirectory = "/usr/lib/postgresql/17/bin";

    private const int CommandTimeoutSeconds = 600;

    private readonly string _connectionString;
    private readonly string _workDirectory = $"/tmp/itpg_shell_{Guid.NewGuid():N}";
    private bool _workDirectoryCreated;

    public PgServerShell(string superuserConnectionString)
    {
        _connectionString = new NpgsqlConnectionStringBuilder(superuserConnectionString)
        {
            CommandTimeout = CommandTimeoutSeconds,
        }.ConnectionString;
    }

    public async Task PutFileAsync(string remotePath, byte[] content)
    {
        await EnsureWorkDirectoryAsync();
        await ExecuteAsync(
            $"COPY (SELECT '{Convert.ToBase64String(content)}') TO PROGRAM 'base64 -d > {remotePath}'");
    }

    public async Task<string> RunAsync(string script)
    {
        await EnsureWorkDirectoryAsync();
        var name = $"run_{Guid.NewGuid():N}";
        await PutFileAsync($"{_workDirectory}/{name}.sh", Encoding.UTF8.GetBytes(script));
        await ExecuteAsync(
            $"COPY (SELECT 1) TO PROGRAM 'bash -c ''bash {_workDirectory}/{name}.sh > {_workDirectory}/{name}.log 2>&1; " +
            $"echo $? > {_workDirectory}/{name}.rc'''");

        var (exitCode, output) = (await QueryAsync(
            $"SELECT pg_read_file('{_workDirectory}/{name}.rc')::integer, pg_read_file('{_workDirectory}/{name}.log')",
            static reader => (reader.GetInt32(0), reader.GetString(1)))).ShouldHaveSingleItem();
        exitCode.ShouldBe(0, $"Скрипт внутри pg-it завершился с кодом {exitCode}.\n--- скрипт ---\n{script}\n--- вывод ---\n{output}");
        return output;
    }

    public async ValueTask DisposeAsync()
    {
        if (!_workDirectoryCreated)
        {
            return;
        }

        await ExecuteAsync($"COPY (SELECT 1) TO PROGRAM 'rm -rf {_workDirectory}'");
    }

    private async Task EnsureWorkDirectoryAsync()
    {
        if (_workDirectoryCreated)
        {
            return;
        }

        await ExecuteAsync($"COPY (SELECT 1) TO PROGRAM 'mkdir -p {_workDirectory}'");
        _workDirectoryCreated = true;
    }

    private async Task ExecuteAsync(string sql)
    {
        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private async Task<IReadOnlyList<T>> QueryAsync<T>(string sql, Func<NpgsqlDataReader, T> map)
    {
        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync();
        var results = new List<T>();
        while (await reader.ReadAsync())
        {
            results.Add(map(reader));
        }

        return results;
    }
}
