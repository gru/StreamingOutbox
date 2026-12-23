using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Partitions;
using CdcOutbox.Core.Replication;
using CdcOutbox.Migrations;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Shouldly;
using Xunit;

namespace CdcOutbox.IntegrationTests;

[Collection("integration")]
public sealed class MigrationsTests(IntegrationFixture fixture)
{
    private const string SchemaName = "outbox";
    private const string PublicationName = CdcOutboxMigrator.DefaultPublicationName;
    private const int PrecreateHours = 48;
    private const int PrecreatedPartitions = PrecreateHours + 1;

    private const string FunctionNamesSql =
        "SELECT p.proname FROM pg_catalog.pg_proc p " +
        "JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace " +
        $"WHERE n.nspname = '{SchemaName}' ORDER BY p.proname";

    private const string NonSecurityDefinerFunctionsSql =
        "SELECT COUNT(*) FROM pg_catalog.pg_proc p " +
        "JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace " +
        $"WHERE n.nspname = '{SchemaName}' AND NOT p.prosecdef";

    private const string AttachedPartitionsSql =
        "SELECT COUNT(*) FROM pg_catalog.pg_inherits i " +
        "JOIN pg_catalog.pg_class p ON p.oid = i.inhparent " +
        "JOIN pg_catalog.pg_namespace n ON n.oid = p.relnamespace " +
        $"WHERE n.nspname = '{SchemaName}' AND p.relname = 'messages_partitioned'";

    private static readonly string[] ExpectedScripts =
    [
        "CdcOutbox.Migrations.Scripts.0001-wal-messages.sql",
        "CdcOutbox.Migrations.Scripts.0002-publication.sql",
        "CdcOutbox.Migrations.Scripts.0003-partition-backup.sql",
    ];

    private static readonly string[] ExpectedFunctions =
    [
        "drop_delivered_partitions",
        "emit_frame",
        "emit_message",
        "ensure_partitions",
        "publish_message",
        "seal_closed_partitions",
    ];

    private string ServerConnectionString =>
        fixture.BuildOptions<PostgresOptions>(PostgresOptions.ConfigurationSection).Value.ConnectionString;

    [Fact]
    public async Task Upgrade_DatabaseWithExistingSchema_CreatesServiceObjects()
    {
        var databaseName = await CreateDatabaseAsync(createSchema: true);
        try
        {
            var connectionString = ConnectionString(databaseName);

            var result = CdcOutboxMigrator.Upgrade(connectionString);

            result.Successful.ShouldBeTrue(result.Error?.ToString());
            result.Scripts.Select(script => script.Name).ShouldBe(ExpectedScripts);
            (await CountObjectsAsync(connectionString, "S", "wal_messages_id_seq")).ShouldBe(1);
            (await NamesAsync(connectionString, FunctionNamesSql)).ShouldBe(ExpectedFunctions);
            (await ScalarAsync(connectionString, NonSecurityDefinerFunctionsSql)).ShouldBe(0);
            (await CountPublicationsAsync(connectionString)).ShouldBe(1);
            (await CountPublishedTablesAsync(connectionString)).ShouldBe(0);
            (await CountObjectsAsync(connectionString, "p", "messages_partitioned")).ShouldBe(1);
            (await CountObjectsAsync(connectionString, "r", "partition_registry")).ShouldBe(1);
            (await ScalarAsync(connectionString, AttachedPartitionsSql)).ShouldBe(PrecreatedPartitions);
            (await ScalarAsync(connectionString, $"SELECT COUNT(*) FROM {SchemaName}.partition_registry"))
                .ShouldBe(PrecreatedPartitions);
            (await ScalarAsync(connectionString, "SELECT COUNT(*) FROM public.schemaversions"))
                .ShouldBe(ExpectedScripts.Length);

            await ExecuteAsync(connectionString, $"SELECT {SchemaName}.emit_frame('\\x4f425801'::bytea)");
            var publishedId = await ScalarAsync(
                connectionString,
                $"SELECT {SchemaName}.publish_message('it_topic'::varchar(255), $1, $2)",
                new byte[] { 1 },
                new byte[] { 2 });
            (await ScalarAsync(
                connectionString,
                $"SELECT COUNT(*) FROM {SchemaName}.messages_partitioned WHERE id = $1",
                publishedId)).ShouldBe(1);
        }
        finally
        {
            await DropDatabaseAsync(databaseName);
        }
    }

    [Fact]
    public async Task Upgrade_MissingSchema_FailsWithoutJournal_ThenSucceedsAfterSchemaCreated()
    {
        var databaseName = await CreateDatabaseAsync(createSchema: false);
        try
        {
            var connectionString = ConnectionString(databaseName);

            var failed = CdcOutboxMigrator.Upgrade(connectionString);

            failed.Successful.ShouldBeFalse();
            failed.Error.ShouldNotBeNull();
            failed.Error.ToString().ShouldContain("does not exist");
            (await CountObjectsAsync(connectionString, "r", "schemaversions", "public")).ShouldBe(0);
            (await ScalarAsync(
                connectionString,
                $"SELECT COUNT(*) FROM pg_catalog.pg_namespace WHERE nspname = '{SchemaName}'")).ShouldBe(0);
            (await CountPublicationsAsync(connectionString)).ShouldBe(0);

            await ExecuteAsync(connectionString, $"CREATE SCHEMA {SchemaName}");
            var result = CdcOutboxMigrator.Upgrade(connectionString);

            result.Successful.ShouldBeTrue(result.Error?.ToString());
            result.Scripts.Select(script => script.Name).ShouldBe(ExpectedScripts);
            (await ScalarAsync(connectionString, "SELECT COUNT(*) FROM public.schemaversions"))
                .ShouldBe(ExpectedScripts.Length);
        }
        finally
        {
            await DropDatabaseAsync(databaseName);
        }
    }

    [Fact]
    public async Task Upgrade_RepeatedRun_AppliesNoScripts_ScriptsAreSafeToReapply()
    {
        var databaseName = await CreateDatabaseAsync(createSchema: true);
        try
        {
            var connectionString = ConnectionString(databaseName);
            var first = CdcOutboxMigrator.Upgrade(connectionString);
            first.Successful.ShouldBeTrue(first.Error?.ToString());
            var partitionsBefore = await ScalarAsync(
                connectionString,
                $"SELECT COUNT(*) FROM {SchemaName}.partition_registry");

            var repeated = CdcOutboxMigrator.Upgrade(connectionString);

            repeated.Successful.ShouldBeTrue(repeated.Error?.ToString());
            repeated.Scripts.ShouldBeEmpty();

            await ExecuteAsync(connectionString, "TRUNCATE TABLE public.schemaversions");
            var reapplied = CdcOutboxMigrator.Upgrade(connectionString);

            reapplied.Successful.ShouldBeTrue(reapplied.Error?.ToString());
            reapplied.Scripts.Select(script => script.Name).ShouldBe(ExpectedScripts);
            (await NamesAsync(connectionString, FunctionNamesSql)).ShouldBe(ExpectedFunctions);
            (await CountPublicationsAsync(connectionString)).ShouldBe(1);
            (await CountObjectsAsync(connectionString, "p", "messages_partitioned")).ShouldBe(1);
            (await CountObjectsAsync(connectionString, "r", "partition_registry")).ShouldBe(1);
            (await ScalarAsync(connectionString, $"SELECT COUNT(*) FROM {SchemaName}.partition_registry"))
                .ShouldBeInRange(partitionsBefore, partitionsBefore + 1);
            (await ScalarAsync(connectionString, "SELECT COUNT(*) FROM public.schemaversions"))
                .ShouldBe(ExpectedScripts.Length);
        }
        finally
        {
            await DropDatabaseAsync(databaseName);
        }
    }

    [Fact]
    public async Task Upgrade_MigratedDatabase_PassesServiceStartupChecks()
    {
        var databaseName = await CreateDatabaseAsync(createSchema: true);
        try
        {
            var connectionString = ConnectionString(databaseName);
            var result = CdcOutboxMigrator.Upgrade(connectionString);
            result.Successful.ShouldBeTrue(result.Error?.ToString());
            var postgres = fixture.BuildOptions<PostgresOptions>(
                PostgresOptions.ConfigurationSection,
                (PostgresOptions.ConfigurationSection + ":ConnectionString", connectionString));
            var replication = fixture.BuildOptions<ReplicationOptions>(
                ReplicationOptions.ConfigurationSection,
                (ReplicationOptions.ConfigurationSection + ":SlotName", "it_slot"),
                (ReplicationOptions.ConfigurationSection + ":PublicationName", PublicationName));

            await new PublicationVerifier(postgres, replication, NullLogger<PublicationVerifier>.Instance)
                .VerifyAsync(CancellationToken.None);
            var ensured = await new PartitionRegistryClient(postgres)
                .EnsurePartitionsAsync(PrecreateHours, CancellationToken.None);

            ensured.FuturePartitionsCount.ShouldBe(PrecreateHours);
        }
        finally
        {
            await DropDatabaseAsync(databaseName);
        }
    }

    private async Task<string> CreateDatabaseAsync(bool createSchema)
    {
        var databaseName = $"it_migrations_{Guid.NewGuid():N}";
        await fixture.ExecuteAsync($"CREATE DATABASE {databaseName}");
        if (createSchema)
        {
            await ExecuteAsync(ConnectionString(databaseName), $"CREATE SCHEMA {SchemaName}");
        }

        return databaseName;
    }

    private Task DropDatabaseAsync(string databaseName) =>
        fixture.ExecuteAsync($"DROP DATABASE {databaseName} WITH (FORCE)");

    private string ConnectionString(string databaseName) =>
        new NpgsqlConnectionStringBuilder(ServerConnectionString) { Database = databaseName }.ConnectionString;

    private static Task<long> CountPublicationsAsync(string connectionString) =>
        ScalarAsync(
            connectionString,
            $"SELECT COUNT(*) FROM pg_catalog.pg_publication WHERE pubname = '{PublicationName}'");

    private static Task<long> CountPublishedTablesAsync(string connectionString) =>
        ScalarAsync(
            connectionString,
            $"SELECT COUNT(*) FROM pg_catalog.pg_publication_tables WHERE pubname = '{PublicationName}'");

    private static Task<long> CountObjectsAsync(
        string connectionString,
        string relKind,
        string relName,
        string schemaName = SchemaName) =>
        ScalarAsync(
            connectionString,
            "SELECT COUNT(*) FROM pg_catalog.pg_class c " +
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace " +
            $"WHERE n.nspname = '{schemaName}' AND c.relkind = '{relKind}' AND c.relname = '{relName}'");

    private static async Task ExecuteAsync(string connectionString, string sql)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<long> ScalarAsync(string connectionString, string sql, params object?[] values)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var value in values)
        {
            command.Parameters.Add(new() { Value = value ?? DBNull.Value });
        }

        return Convert.ToInt64(await command.ExecuteScalarAsync());
    }

    private static async Task<IReadOnlyList<string>> NamesAsync(string connectionString, string sql)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync();
        var names = new List<string>();
        while (await reader.ReadAsync())
        {
            names.Add(reader.GetString(0));
        }

        return names;
    }
}
