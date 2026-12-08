using System.Data;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Processing;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using NpgsqlTypes;

namespace CdcOutbox.Core.Replication;

/// <summary>
/// Создаёт слот репликации при старте, если тот отсутствует.
/// </summary>
public sealed class OutboxSlotProvisioner(
    IOptions<PostgresOptions> postgres,
    IOptions<ReplicationOptions> replication,
    ILogger<OutboxSlotProvisioner> logger) : IOutboxSlotCatalog
{
    private const int RecoveryAdvisoryLockClassId = 741852964;

    private readonly string _noPoolConnectionString = new NpgsqlConnectionStringBuilder(postgres.Value.ConnectionString)
    {
        Pooling = false,
    }.ConnectionString;

    private readonly ReplicationOptions _replication = replication.Value;

    /// <summary>
    /// Создаёт слот при отсутствии и валидирует существующий.
    /// </summary>
    /// <param name="cancellationToken">Токен остановки.</param>
    public async Task EnsureAsync(CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(_noPoolConnectionString);
        await connection.OpenAsync(cancellationToken);
        await EnsureOnConnectionAsync(connection, cancellationToken);
    }

    /// <summary>
    /// Открывает выделенное непулируемое соединение к primary PostgreSQL, проверяет роль primary,
    /// опционально берёт сессионный advisory lock на слот и фиксирует <c>system_identifier</c> кластера.
    /// </summary>
    /// <param name="acquireRecoveryLock">Удерживать сессионный <c>pg_advisory_lock</c> на слот на время жизни сессии.</param>
    /// <param name="cancellationToken">Токен остановки.</param>
    /// <returns>Закреплённая primary-сессия; освобождение закрывает соединение и снимает advisory lock.</returns>
    public async Task<PinnedPrimarySession> OpenPinnedPrimarySessionAsync(
        bool acquireRecoveryLock,
        CancellationToken cancellationToken)
    {
        var connection = new NpgsqlConnection(_noPoolConnectionString);
        try
        {
            await connection.OpenAsync(cancellationToken);
            await EnsurePrimaryAsync(connection, cancellationToken);

            if (acquireRecoveryLock)
            {
                await using var lockCommand = new NpgsqlCommand(
                    "SELECT pg_catalog.pg_advisory_lock($1, pg_catalog.hashtext($2))",
                    connection)
                {
                    CommandTimeout = 0,
                };
                lockCommand.Parameters.Add(new NpgsqlParameter<int>
                {
                    TypedValue = RecoveryAdvisoryLockClassId,
                    NpgsqlDbType = NpgsqlDbType.Integer,
                });
                lockCommand.Parameters.Add(new NpgsqlParameter<string>
                {
                    TypedValue = _replication.SlotName,
                    NpgsqlDbType = NpgsqlDbType.Text,
                });
                await lockCommand.ExecuteNonQueryAsync(cancellationToken);

                // Повторная проверка primary после ожидания блокировки.
                await EnsurePrimaryAsync(connection, cancellationToken);
            }

            var (systemIdentifier, timeline) = await ReadPrimaryIdentityAsync(connection, cancellationToken);
            return new PinnedPrimarySession(this, connection, systemIdentifier, timeline);
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    /// <inheritdoc />
    public async Task<SlotCatalogEntry?> FindSlotAsync(CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(_noPoolConnectionString);
        await connection.OpenAsync(cancellationToken);
        return await ReadSlotAsync(connection, cancellationToken);
    }

    /// <inheritdoc />
    public async Task<bool> IsInRecoveryAsync(CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(_noPoolConnectionString);
        await connection.OpenAsync(cancellationToken);
        return await IsInRecoveryAsync(connection, cancellationToken);
    }

    /// <inheritdoc />
    public async Task<long> GetSystemIdentifierAsync(CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(_noPoolConnectionString);
        await connection.OpenAsync(cancellationToken);
        return await ReadSystemIdentifierAsync(connection, cancellationToken);
    }

    /// <summary>
    /// Возвращает пару (<c>system_identifier</c>, WAL <c>timeline</c>) текущего primary PostgreSQL.
    /// </summary>
    /// <param name="cancellationToken">Токен остановки.</param>
    /// <returns>Идентификатор кластера и текущий timeline.</returns>
    public async Task<(long SystemIdentifier, int Timeline)> GetPrimaryIdentityAsync(CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(_noPoolConnectionString);
        await connection.OpenAsync(cancellationToken);
        await EnsurePrimaryAsync(connection, cancellationToken);
        return await ReadPrimaryIdentityAsync(connection, cancellationToken);
    }

    /// <summary>
    /// Проверяет, что подключение указывает на primary PostgreSQL (а не standby в recovery).
    /// </summary>
    /// <param name="cancellationToken">Токен остановки.</param>
    public async Task EnsurePrimaryAsync(CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(_noPoolConnectionString);
        await connection.OpenAsync(cancellationToken);
        await EnsurePrimaryAsync(connection, cancellationToken);
    }

    /// <summary>
    /// Возвращает confirmed_flush слота.
    /// </summary>
    /// <param name="cancellationToken">Токен остановки.</param>
    /// <returns>Позиция confirmed_flush; null, если слота нет или confirmed_flush пуст.</returns>
    public async Task<ulong?> GetConfirmedFlushAsync(CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(_noPoolConnectionString);
        await connection.OpenAsync(cancellationToken);
        return await ReadConfirmedFlushAsync(connection, cancellationToken);
    }

    /// <summary>
    /// Возвращает разницу confirmed_flush слота с переданной позицией, байт.
    /// </summary>
    /// <param name="lsn">Позиция для сравнения.</param>
    /// <param name="cancellationToken">Токен остановки.</param>
    /// <returns>Разница: положительная — позиция позади confirmed_flush, отрицательная — опережает; null, если сравнивать не с чем.</returns>
    public async Task<long?> GetConfirmedFlushDiffAsync(ulong lsn, CancellationToken cancellationToken)
    {
        await using var connection = new NpgsqlConnection(_noPoolConnectionString);
        await connection.OpenAsync(cancellationToken);
        return await ReadConfirmedFlushDiffAsync(connection, lsn, cancellationToken);
    }

    /// <summary>
    /// Возвращает описание проблемы существующего слота с плагином, отличным от pgoutput.
    /// </summary>
    /// <param name="slotName">Имя слота.</param>
    /// <param name="plugin">Плагин слота; null, если в каталоге пусто.</param>
    /// <returns>Описание проблемы; null, если слот пригоден.</returns>
    public static string? FindExistingSlotIssue(string slotName, string? plugin)
    {
        if (plugin != "pgoutput")
        {
            return $"Слот '{slotName}' существует с плагином '{plugin ?? "<пусто>"}', ожидается 'pgoutput'. " +
                   "Пересоздание не выполняется автоматически — устрани вручную и перезапусти сервис.";
        }

        return null;
    }

    /// <summary>
    /// Возвращает описание проблемы инвалидированного слота.
    /// </summary>
    /// <param name="slotName">Имя слота.</param>
    /// <param name="slot">Запись слота в каталоге.</param>
    /// <returns>Описание проблемы; null, если слот валиден.</returns>
    public static string? FindExistingSlotInvalidationIssue(string slotName, SlotCatalogEntry slot)
    {
        if (!slot.IsInvalidated)
        {
            return null;
        }

        return $"Слот '{slotName}' инвалидирован сервером (wal_status={slot.WalStatus ?? "<пусто>"}, " +
               $"invalidation_reason={slot.InvalidationReason ?? "<пусто>"}): WAL утерян, чтение невозможно.";
    }

    /// <summary>
    /// Возвращает предупреждение о существующем слоте без failover.
    /// </summary>
    /// <param name="slotName">Имя слота.</param>
    /// <param name="failover">Флаг failover слота; null, если в каталоге пусто.</param>
    /// <returns>Текст предупреждения; null, если failover включён.</returns>
    public static string? FindSlotFailoverWarning(string slotName, bool? failover)
    {
        if (failover == true)
        {
            return null;
        }

        return $"Слот '{slotName}' существует без failover: чтению флаг не требуется, но слот не синхронизируется " +
               "на standby и не переживёт promotion — после смены primary сервис создаст слот заново с текущей " +
               "позиции WAL, недоставленное окно до последнего подтверждения потребует восстановления вручную.";
    }

    /// <summary>
    /// Возвращает понятное описание известной ошибки создания слота (wal_level &lt; logical).
    /// </summary>
    /// <param name="sqlState">SQLSTATE ошибки PostgreSQL.</param>
    /// <param name="serverMessage">Сообщение сервера.</param>
    /// <returns>Описание причины; null, если ошибка не распознана.</returns>
    public static string? MapSlotCreationIssue(string? sqlState, string serverMessage)
    {
        if (sqlState == PostgresErrorCodes.ObjectNotInPrerequisiteState &&
            serverMessage.Contains("wal_level", StringComparison.OrdinalIgnoreCase))
        {
            return "Сервер PostgreSQL не готов к логическому декодированию: wal_level < logical. " +
                   "Включи wal_level=logical на сервере и перезапусти сервис.";
        }

        return null;
    }

    private async Task EnsureOnConnectionAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await EnsurePrimaryAsync(connection, cancellationToken);

        var existing = await ReadSlotAsync(connection, cancellationToken);
        if (existing is not null)
        {
            AcceptExistingSlot(existing);
            return;
        }

        try
        {
            var restartLsn = await CreateSlotAsync(connection, cancellationToken);
            logger.LogInformation(
                "Слот '{SlotName}' создан (plugin=pgoutput, failover=true, restart_lsn={RestartLsn}).",
                _replication.SlotName, restartLsn);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.DuplicateObject)
        {
            existing = await ReadSlotAsync(connection, cancellationToken);
            if (existing is null)
            {
                throw;
            }

            logger.LogInformation("Слот '{SlotName}' создан параллельным экземпляром.", _replication.SlotName);
            AcceptExistingSlot(existing);
        }
        catch (PostgresException ex)
        {
            var mapped = MapSlotCreationIssue(ex.SqlState, ex.MessageText);
            if (mapped is not null)
            {
                throw new StartupCheckException($"{mapped} Ответ сервера: {ex.MessageText}", ex);
            }

            throw;
        }
    }

    private async Task DropSlotOnConnectionAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await EnsurePrimaryAsync(connection, cancellationToken);

        await using var command = new NpgsqlCommand("SELECT pg_drop_replication_slot($1)", connection);
        command.Parameters.Add(new() { Value = _replication.SlotName });

        try
        {
            await command.ExecuteNonQueryAsync(cancellationToken);
            logger.LogWarning(
                "Слот '{SlotName}' удалён перед пересозданием при авто-восстановлении.",
                _replication.SlotName);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedObject)
        {
            logger.LogInformation("Слот '{SlotName}' уже отсутствует на сервере.", _replication.SlotName);
        }
    }

    private async Task<ulong> CreateFailoverSlotOnConnectionAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await EnsurePrimaryAsync(connection, cancellationToken);

        try
        {
            var lsnText = await CreateSlotAsync(connection, cancellationToken);
            var parsed = LsnText.TryParse(lsnText);
            if (parsed is not { } lsn)
            {
                throw new InvalidOperationException(
                    $"Не удалось разобрать стартовый LSN '{lsnText}' после создания слота '{_replication.SlotName}'.");
            }

            logger.LogInformation(
                "Слот '{SlotName}' создан на закреплённой сессии (plugin=pgoutput, failover=true, lsn={StartLsn}).",
                _replication.SlotName,
                lsnText);
            return lsn;
        }
        catch (PostgresException ex)
        {
            var mapped = MapSlotCreationIssue(ex.SqlState, ex.MessageText);
            if (mapped is not null)
            {
                throw new StartupCheckException($"{mapped} Ответ сервера: {ex.MessageText}", ex);
            }

            throw;
        }
    }

    private void AcceptExistingSlot(SlotCatalogEntry slot)
    {
        var issue = FindExistingSlotIssue(_replication.SlotName, slot.Plugin);
        if (issue is not null)
        {
            throw new StartupCheckException(issue);
        }

        var invalidationIssue = FindExistingSlotInvalidationIssue(_replication.SlotName, slot);
        if (invalidationIssue is not null)
        {
            throw new StartupCheckException(invalidationIssue);
        }

        logger.LogInformation(
            "Слот '{SlotName}' уже существует (plugin={Plugin}, failover={Failover}, wal_status={WalStatus}).",
            _replication.SlotName,
            slot.Plugin,
            slot.Failover,
            slot.WalStatus);

        var warning = FindSlotFailoverWarning(_replication.SlotName, slot.Failover);
        if (warning is not null)
        {
            logger.LogWarning("{Warning}", warning);
        }
    }

    private async Task<SlotCatalogEntry?> ReadSlotAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            "SELECT plugin, failover, wal_status, invalidation_reason FROM pg_replication_slots WHERE slot_name = $1",
            connection);
        command.Parameters.Add(new() { Value = _replication.SlotName });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var plugin = reader.IsDBNull(0) ? null : reader.GetString(0);
        var failover = reader.IsDBNull(1) ? null : (bool?)reader.GetBoolean(1);
        var walStatus = reader.IsDBNull(2) ? null : reader.GetString(2);
        var invalidationReason = reader.IsDBNull(3) ? null : reader.GetString(3);
        return new SlotCatalogEntry(plugin, failover, walStatus, invalidationReason);
    }

    private async Task<ulong?> ReadConfirmedFlushAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            connection);
        command.Parameters.Add(new() { Value = _replication.SlotName });

        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is null || result is DBNull ? null : LsnText.TryParse(result.ToString());
    }

    private async Task<long?> ReadConfirmedFlushDiffAsync(NpgsqlConnection connection, ulong lsn, CancellationToken cancellationToken)
    {
        // сравнение выполняет сервер: текстовую форму LSN разбирает парсер
        // pg_lsn самой реализации PostgreSQL — сервис не зависит от формата вывода
        await using var command = new NpgsqlCommand(
            "SELECT pg_wal_lsn_diff(confirmed_flush_lsn, $1::pg_lsn) FROM pg_replication_slots WHERE slot_name = $2",
            connection);
        command.Parameters.Add(new() { Value = LsnText.Format(lsn) });
        command.Parameters.Add(new() { Value = _replication.SlotName });

        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is null || result is DBNull ? null : Convert.ToInt64(result);
    }

    private async Task<string> CreateSlotAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            "SELECT lsn::text FROM pg_create_logical_replication_slot(slot_name => $1, plugin => 'pgoutput', failover => true)",
            connection)
        {
            // создание логического слота ждёт завершения активных пишущих транзакций —
            // 30-секундный дефолт Npgsql не должен рвать ожидание, отмена идёт через cancellationToken
            CommandTimeout = 0,
        };
        command.Parameters.Add(new() { Value = _replication.SlotName });

        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result?.ToString() ?? string.Empty;
    }

    private static async Task<long> ReadSystemIdentifierAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("SELECT system_identifier FROM pg_catalog.pg_control_system()", connection);
        var result = await command.ExecuteScalarAsync(cancellationToken);
        if (result is null || result is DBNull)
        {
            throw new InvalidOperationException("PostgreSQL не вернул system_identifier из pg_control_system().");
        }

        return Convert.ToInt64(result);
    }

    private static async Task<(long SystemIdentifier, int Timeline)> ReadPrimaryIdentityAsync(
        NpgsqlConnection connection,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            "SELECT system_identifier, " +
            "('x' || left(pg_catalog.pg_walfile_name(pg_catalog.pg_current_wal_lsn()), 8))::bit(32)::integer " +
            "FROM pg_catalog.pg_control_system()",
            connection);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            throw new InvalidOperationException("PostgreSQL не вернул system_identifier и timeline primary.");
        }

        return (reader.GetInt64(0), reader.GetInt32(1));
    }

    private static async Task EnsurePrimaryAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        if (await IsInRecoveryAsync(connection, cancellationToken))
        {
            throw new InvalidOperationException(
                "Соединение с PostgreSQL указывает на сервер в recovery (pg_is_in_recovery=t), а не на primary: " +
                "логический слот создаётся и потребляется только на primary. " +
                "Проверь, что строка подключения указывает на primary.");
        }
    }

    private static async Task<bool> IsInRecoveryAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("SELECT pg_is_in_recovery()", connection);
        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is true;
    }

    /// <summary>
    /// Закреплённое соединение к primary PostgreSQL (без пула), удерживающее сессионный advisory lock
    /// на время стартовой сверки и 24/7 восстановления, чтобы конкурирующие лидеры не могли перебить слот.
    /// </summary>
    public sealed class PinnedPrimarySession(
        OutboxSlotProvisioner owner,
        NpgsqlConnection connection,
        long systemIdentifier,
        int timeline) : IAsyncDisposable
    {
        /// <summary>
        /// Идентификатор кластера PostgreSQL, считанный на этом закреплённом соединении.
        /// </summary>
        public long SystemIdentifier { get; } = systemIdentifier;

        /// <summary>
        /// Идентификатор ветки WAL (timeline) primary PostgreSQL, считанный на этом закреплённом соединении.
        /// </summary>
        public int Timeline { get; } = timeline;

        /// <summary>
        /// Открыть <c>REPEATABLE READ</c>-транзакцию прямо на этом закреплённом соединении
        /// (удерживая сессионный advisory lock активным и исключая разрыв простоя прокси).
        /// </summary>
        /// <param name="cancellationToken">Токен остановки.</param>
        /// <returns>Открытая транзакция.</returns>
        public ValueTask<NpgsqlTransaction> BeginRepeatableReadTransactionAsync(CancellationToken cancellationToken) =>
            connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);

        /// <summary>
        /// Создать SQL-команду на закреплённом соединении в рамках переданной транзакции.
        /// </summary>
        /// <param name="sql">Текст SQL.</param>
        /// <param name="transaction">Активная транзакция этой сессии.</param>
        /// <returns>Команда Npgsql.</returns>
        public NpgsqlCommand CreateCommand(string sql, NpgsqlTransaction transaction) =>
            new(sql, connection, transaction);

        /// <summary>
        /// Возвращает запись слота на этом соединении.
        /// </summary>
        /// <param name="cancellationToken">Токен остановки.</param>
        /// <returns>Запись слота или null.</returns>
        public Task<SlotCatalogEntry?> FindSlotAsync(CancellationToken cancellationToken) =>
            owner.ReadSlotAsync(connection, cancellationToken);

        /// <summary>
        /// Возвращает <c>confirmed_flush_lsn</c> слота на этом соединении.
        /// </summary>
        /// <param name="cancellationToken">Токен остановки.</param>
        /// <returns>Позиция или null.</returns>
        public Task<ulong?> GetConfirmedFlushAsync(CancellationToken cancellationToken) =>
            owner.ReadConfirmedFlushAsync(connection, cancellationToken);

        /// <summary>
        /// Возвращает разницу <c>confirmed_flush_lsn</c> и переданного LSN на этом соединении.
        /// </summary>
        /// <param name="lsn">Позиция checkpoint.</param>
        /// <param name="cancellationToken">Токен остановки.</param>
        /// <returns>Разница в байтах или null.</returns>
        public Task<long?> GetConfirmedFlushDiffAsync(ulong lsn, CancellationToken cancellationToken) =>
            owner.ReadConfirmedFlushDiffAsync(connection, lsn, cancellationToken);

        /// <summary>
        /// Повторно проверяет, что закреплённое соединение всё ещё обслуживается primary.
        /// </summary>
        /// <param name="cancellationToken">Токен остановки.</param>
        /// <returns>Задача проверки.</returns>
        public Task EnsurePrimaryAsync(CancellationToken cancellationToken) =>
            OutboxSlotProvisioner.EnsurePrimaryAsync(connection, cancellationToken);

        /// <summary>
        /// Идемпотентно создаёт или валидирует слот на этом соединении.
        /// </summary>
        /// <param name="cancellationToken">Токен остановки.</param>
        /// <returns>Задача проверки/создания.</returns>
        public Task EnsureSlotAsync(CancellationToken cancellationToken) =>
            owner.EnsureOnConnectionAsync(connection, cancellationToken);

        /// <summary>
        /// Удаляет слот (если существует) строго на этом закреплённом соединении.
        /// </summary>
        /// <param name="cancellationToken">Токен остановки.</param>
        /// <returns>Задача удаления.</returns>
        public Task DropSlotIfExistsAsync(CancellationToken cancellationToken) =>
            owner.DropSlotOnConnectionAsync(connection, cancellationToken);

        /// <summary>
        /// Создаёт failover-слот строго на этом закреплённом соединении и возвращает его стартовый LSN.
        /// </summary>
        /// <param name="cancellationToken">Токен остановки.</param>
        /// <returns>Стартовый LSN слота.</returns>
        public Task<ulong> CreateFailoverSlotAndReturnLsnAsync(CancellationToken cancellationToken) =>
            owner.CreateFailoverSlotOnConnectionAsync(connection, cancellationToken);

        /// <inheritdoc />
        public ValueTask DisposeAsync() => connection.DisposeAsync();
    }
}
