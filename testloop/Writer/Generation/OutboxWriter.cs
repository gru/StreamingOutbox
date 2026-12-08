using System.Net.Sockets;
using Npgsql;
using NpgsqlTypes;
using Writer.Configuration;

namespace Writer.Generation;

public enum BatchOutcome
{
    /// <summary>
    /// Commit подтверждён в этой попытке.
    /// </summary>
    Committed,
    /// <summary>
    /// Остановка во время ожидания ретрая — исход commit не определён.
    /// </summary>
    Cancelled,
    /// <summary>
    /// Нетранзиентная ошибка SQL.
    /// </summary>
    Fatal,
}

/// <summary>
/// Запись батчей в WAL от sys_writer (outbox.emit_frame). Единственный
/// NpgsqlDataSource — напрямую через HAProxy (пул 72); соединения ленивые.
/// </summary>
/// <param name="options">Конфигурация подключения и прикладной БД.</param>
public sealed class OutboxWriter(WriterOptions options) : IAsyncDisposable
{

    /// <summary>
    /// Потолок размера батча прогона.
    /// </summary>
    public const int MaxBatchSize = 5000;

    private const int PoolSize = 72;

    private const string EmitFrameSql = "SELECT outbox.emit_frame($1, $2)";

    private const string InsertBackupBatchSql =
        "INSERT INTO outbox.messages_partitioned (id, topic, key, body, headers) " +
        "SELECT * FROM unnest($1::bigint[], $2::varchar[], $3::bytea[], $4::bytea[], $5::varchar[]) " +
        "ON CONFLICT DO NOTHING";

    private static readonly HashSet<string> TransientSqlStates = new()
    {
        "08000", "08003", "08006", "08001", "08004", "08007",
        "53300",
        "57P01", "57P02", "57P03",
        "40001", "40P01",
        "55P03",
        "54000",
    };

    private long _walIdSequence = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() * 1000L;

    /// <summary>
    /// Единственный DataSource: напрямую через HAProxy; для /ready.
    /// </summary>
    public NpgsqlDataSource Source { get; } =
        BuildSource(options.Connection.Host, options.Connection.Port, options.Connection.Database, PoolSize);

    /// <summary>
    /// Резервирует count значений id из локального монотонного счётчика (без обращения к БД).
    /// </summary>
    public long[] ReserveIds(int count)
    {
        if (count <= 0) return Array.Empty<long>();
        var end = Interlocked.Add(ref _walIdSequence, count);
        var start = end - count + 1;
        var ids = new long[count];
        for (var idx = 0; idx < count; idx++) ids[idx] = start + idx;
        return ids;
    }

    /// <summary>
    /// Записывает батч одной транзакцией: опциональный батч-INSERT в страховочную таблицу
    /// + один кадр OBX v1 в WAL → commit.
    /// Транзиентные сбои ретраются тем же кадром. hardCt прерывает попытки немедленно;
    /// stopCt — только ожидание между ретраями.
    /// </summary>
    public async Task<BatchResult> WriteBatchAsync(
        GeneratedMessage[] batch,
        string walMessagePrefix,
        bool writeBackupTable,
        CancellationToken hardCt,
        CancellationToken stopCt)
    {
        var source = Source;
        var frame = WalFrameEncoder.Encode(batch);
        var attempts = 0;
        string? lastTransient = null;
        var totalSw = System.Diagnostics.Stopwatch.StartNew();

        while (true)
        {
            attempts++;
            try
            {
                await using var conn = await source.OpenConnectionAsync(hardCt);
                await using var tx = await conn.BeginTransactionAsync(hardCt);

                if (writeBackupTable && batch.Length > 0)
                {
                    await InsertBackupBatchAsync(conn, tx, batch, hardCt);
                }

                await using var emit = new NpgsqlCommand(EmitFrameSql, conn, tx);
                emit.Parameters.Add(new NpgsqlParameter<byte[]> { NpgsqlDbType = NpgsqlDbType.Bytea, TypedValue = frame });
                emit.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = walMessagePrefix });
                await emit.ExecuteNonQueryAsync(hardCt);

                var commitSw = System.Diagnostics.Stopwatch.StartNew();
                await tx.CommitAsync(hardCt);
                return new BatchResult(BatchOutcome.Committed, attempts,
                    totalSw.Elapsed.TotalMilliseconds, commitSw.Elapsed.TotalMilliseconds);
            }
            catch (OperationCanceledException) when (hardCt.IsCancellationRequested)
            {
                return new BatchResult(BatchOutcome.Cancelled, attempts,
                    totalSw.Elapsed.TotalMilliseconds, 0, LastTransientError: lastTransient);
            }
            catch (Exception ex) when (IsTransient(ex))
            {
                lastTransient = ex.Message;
                using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(stopCt, hardCt);
                try
                {
                    await Task.Delay(BackoffDelay(attempts), waitCts.Token);
                }
                catch (OperationCanceledException)
                {
                    return new BatchResult(BatchOutcome.Cancelled, attempts,
                        totalSw.Elapsed.TotalMilliseconds, 0, LastTransientError: lastTransient);
                }
            }
            catch (Exception ex)
            {
                var detail = ex is PostgresException pg ? $"{pg.SqlState}: {pg.MessageText}" : ex.Message;
                return new BatchResult(BatchOutcome.Fatal, attempts,
                    totalSw.Elapsed.TotalMilliseconds, 0, FatalError: detail, LastTransientError: lastTransient);
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        await Source.DisposeAsync();
    }

    private static async Task InsertBackupBatchAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        GeneratedMessage[] batch,
        CancellationToken ct)
    {
        var ids = new long[batch.Length];
        var topics = new string[batch.Length];
        var keys = new byte[batch.Length][];
        var bodies = new byte[batch.Length][];
        var headers = new string[batch.Length];

        for (var i = 0; i < batch.Length; i++)
        {
            var m = batch[i];
            ids[i] = m.Id;
            topics[i] = m.Topic;
            keys[i] = m.Key;
            bodies[i] = m.Body;
            headers[i] = m.Headers;
        }

        // created_at не передаём: PostgreSQL подставляет DEFAULT clock_timestamp() на каждой попытке,
        // поэтому ретрай после простоя через границу часа попадает в активную партицию, а не в запломбированную.
        await using var insert = new NpgsqlCommand(InsertBackupBatchSql, conn, tx);
        insert.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = ids });
        insert.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Varchar, TypedValue = topics });
        insert.Parameters.Add(new NpgsqlParameter<byte[][]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, TypedValue = keys });
        insert.Parameters.Add(new NpgsqlParameter<byte[][]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, TypedValue = bodies });
        insert.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Varchar, TypedValue = headers });
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static NpgsqlDataSource BuildSource(string host, int port, DatabaseOptions db, int maxPool)
    {
        var csb = new NpgsqlConnectionStringBuilder
        {
            Host = host,
            Port = port,
            Database = db.Name,
            Username = db.Username,
            Password = db.Password,
            MaxPoolSize = maxPool,
            MinPoolSize = 2,
            Timeout = 15,
            CommandTimeout = 60,
        };
        return NpgsqlDataSource.Create(csb);
    }

    /// <summary>
    /// Транзиентные для стенда сбои; ошибки прав/схемы/ограничений сюда не входят.
    /// </summary>
    private static bool IsTransient(Exception ex) => ex switch
    {
        PostgresException pe => TransientSqlStates.Contains(pe.SqlState),
        NpgsqlException { InnerException: SocketException or IOException or TimeoutException } => true,
        NpgsqlException { InnerException: PostgresException pe2 } => TransientSqlStates.Contains(pe2.SqlState),
        _ => false,
    };

    private static TimeSpan BackoffDelay(int attempt)
    {
        var cap = 5000.0;
        var ms = Math.Min(250.0 * (1L << Math.Min(attempt - 1, 14)), cap);
        var jittered = ms * (0.7 + 0.6 * Random.Shared.NextDouble());
        return TimeSpan.FromMilliseconds(Math.Clamp(jittered, 50, cap));
    }

}
