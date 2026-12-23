using System.Globalization;
using System.Transactions;
using Npgsql;
using NpgsqlTypes;

namespace CdcOutbox.Writer;

/// <summary>
/// Отправка outbox-сообщений в WAL через функции записи PostgreSQL.
/// </summary>
public sealed class OutboxWriter
{
    private const string EmitFrameSql = "SELECT outbox.emit_frame($1, $2)";

    private const string EmitMessageSql =
        "SELECT outbox.emit_message(" +
        "p_topic => $1, p_key => $2, p_body => $3, p_headers => $4, " +
        "p_partition => $5, p_producer_key => $6, p_prefix => $7)";

    private const string PublishMessageSql =
        "SELECT outbox.publish_message(" +
        "p_topic => $1, p_key => $2, p_body => $3, p_headers => $4, " +
        "p_partition => $5, p_producer_key => $6, p_prefix => $7, p_write_to_table => true)";

    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Отправщик сообщений outbox.
    /// </summary>
    /// <param name="walMessagePrefix">Префикс WAL-сообщений outbox-потока.</param>
    /// <param name="timeProvider">Источник календарного времени; по умолчанию системный.</param>
    public OutboxWriter(string walMessagePrefix, TimeProvider? timeProvider = null)
    {
        if (string.IsNullOrWhiteSpace(walMessagePrefix))
        {
            throw new ArgumentException("Префикс WAL-сообщений не задан.", nameof(walMessagePrefix));
        }

        WalMessagePrefix = walMessagePrefix.Trim();
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Префикс WAL-сообщений outbox-потока.
    /// </summary>
    public string WalMessagePrefix { get; }

    /// <summary>
    /// Отправить сообщение в транзакции Npgsql: кадр собирает база данных, идентификатор присваивает последовательность.
    /// </summary>
    /// <param name="transaction">Транзакция бизнес-изменения.</param>
    /// <param name="message">Сообщение; идентификатор не задан.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    /// <returns>Идентификатор сообщения.</returns>
    public async Task<long> EmitMessageAsync(
        NpgsqlTransaction transaction,
        OutboxMessage message,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ThrowIfInvalid(OutboxMessageValidator.FindIssue(message, clientAssignedId: false), nameof(message));
        ArgumentNullException.ThrowIfNull(transaction);

        var connection = GetConnection(transaction);
        return await EmitMessageCoreAsync(connection, transaction, message, cancellationToken);
    }

    /// <summary>
    /// Отправить сообщение в ambient-транзакции: кадр собирает база данных, идентификатор присваивает последовательность.
    /// </summary>
    /// <param name="connection">Открытое соединение бизнес-изменений; подключается к текущей ambient-транзакции.</param>
    /// <param name="message">Сообщение; идентификатор не задан.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    /// <returns>Идентификатор сообщения.</returns>
    public async Task<long> EmitMessageAsync(
        NpgsqlConnection connection,
        OutboxMessage message,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ThrowIfInvalid(OutboxMessageValidator.FindIssue(message, clientAssignedId: false), nameof(message));
        ArgumentNullException.ThrowIfNull(connection);
        EnlistInAmbientTransaction(connection);

        return await EmitMessageCoreAsync(connection, null, message, cancellationToken);
    }

    /// <summary>
    /// Отправить сообщение со страховочной строкой в часовой партиции в транзакции Npgsql.
    /// </summary>
    /// <param name="transaction">Транзакция бизнес-изменения.</param>
    /// <param name="message">Сообщение; идентификатор не задан.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    /// <returns>Идентификатор сообщения.</returns>
    public async Task<long> PublishMessageAsync(
        NpgsqlTransaction transaction,
        OutboxMessage message,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ThrowIfInvalid(OutboxMessageValidator.FindIssue(message, clientAssignedId: false), nameof(message));
        ArgumentNullException.ThrowIfNull(transaction);

        var connection = GetConnection(transaction);
        return await PublishMessageCoreAsync(connection, transaction, message, cancellationToken);
    }

    /// <summary>
    /// Отправить сообщение со страховочной строкой в часовой партиции в ambient-транзакции.
    /// </summary>
    /// <param name="connection">Открытое соединение бизнес-изменений; подключается к текущей ambient-транзакции.</param>
    /// <param name="message">Сообщение; идентификатор не задан.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    /// <returns>Идентификатор сообщения.</returns>
    public async Task<long> PublishMessageAsync(
        NpgsqlConnection connection,
        OutboxMessage message,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ThrowIfInvalid(OutboxMessageValidator.FindIssue(message, clientAssignedId: false), nameof(message));
        ArgumentNullException.ThrowIfNull(connection);
        EnlistInAmbientTransaction(connection);

        return await PublishMessageCoreAsync(connection, null, message, cancellationToken);
    }

    /// <summary>
    /// Отправить батч одним кадром OBX v1, собранным на стороне клиента, в транзакции Npgsql.
    /// </summary>
    /// <param name="transaction">Транзакция бизнес-изменения.</param>
    /// <param name="messages">Сообщения; идентификаторы заданы и уникальны.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    /// <returns>Задача отправки.</returns>
    public async Task EmitFrameAsync(
        NpgsqlTransaction transaction,
        IReadOnlyList<OutboxMessage> messages,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        ThrowIfInvalid(OutboxMessageValidator.FindFrameIssue(messages), nameof(messages));
        ArgumentNullException.ThrowIfNull(transaction);

        await EmitFrameCoreAsync(GetConnection(transaction), transaction, messages, cancellationToken);
    }

    /// <summary>
    /// Отправить батч одним кадром OBX v1, собранным на стороне клиента, в ambient-транзакции.
    /// </summary>
    /// <param name="connection">Открытое соединение бизнес-изменений; подключается к текущей ambient-транзакции.</param>
    /// <param name="messages">Сообщения; идентификаторы заданы и уникальны.</param>
    /// <param name="cancellationToken">Токен отмены.</param>
    /// <returns>Задача отправки.</returns>
    public async Task EmitFrameAsync(
        NpgsqlConnection connection,
        IReadOnlyList<OutboxMessage> messages,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        ThrowIfInvalid(OutboxMessageValidator.FindFrameIssue(messages), nameof(messages));
        ArgumentNullException.ThrowIfNull(connection);
        EnlistInAmbientTransaction(connection);

        await EmitFrameCoreAsync(connection, null, messages, cancellationToken);
    }

    private static NpgsqlConnection GetConnection(NpgsqlTransaction transaction)
    {
        try
        {
            // сверка состояния транзакции драйвером
            _ = transaction.IsolationLevel;
        }
        catch (Exception exception) when (exception is InvalidOperationException or ObjectDisposedException)
        {
            throw new InvalidOperationException("Транзакция уже завершена.", exception);
        }

        return transaction.Connection ?? throw new InvalidOperationException("Транзакция уже завершена.");
    }

    private static void EnlistInAmbientTransaction(NpgsqlConnection connection)
    {
        var ambient = Transaction.Current;
        if (ambient is null)
        {
            throw new InvalidOperationException("Ambient-транзакция отсутствует.");
        }

        if (!IsActive(ambient))
        {
            throw new InvalidOperationException("Ambient-транзакция уже завершена.");
        }

        connection.EnlistTransaction(ambient);
    }

    private static bool IsActive(Transaction transaction)
    {
        try
        {
            return transaction.TransactionInformation.Status == TransactionStatus.Active;
        }
        catch (ObjectDisposedException)
        {
            return false;
        }
    }

    private async Task<long> EmitMessageCoreAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        OutboxMessage message,
        CancellationToken cancellationToken)
    {
        await using var command = CreateMessageCommand(connection, transaction, EmitMessageSql, message);
        var id = await command.ExecuteScalarAsync(cancellationToken);
        return Convert.ToInt64(id, CultureInfo.InvariantCulture);
    }

    private async Task<long> PublishMessageCoreAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        OutboxMessage message,
        CancellationToken cancellationToken)
    {
        await using var command = CreateMessageCommand(connection, transaction, PublishMessageSql, message);
        var id = await command.ExecuteScalarAsync(cancellationToken);
        return Convert.ToInt64(id, CultureInfo.InvariantCulture);
    }

    private async Task EmitFrameCoreAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        IReadOnlyList<OutboxMessage> messages,
        CancellationToken cancellationToken)
    {
        var createdAt = _timeProvider.GetUtcNow().UtcDateTime;
        var frame = ObxFrameEncoder.Encode(messages, createdAt);
        await using var command = new NpgsqlCommand(EmitFrameSql, connection, transaction);
        AddParameter(command, NpgsqlDbType.Bytea, frame);
        AddParameter(command, NpgsqlDbType.Text, WalMessagePrefix);
        await command.ExecuteScalarAsync(cancellationToken);
    }

    private NpgsqlCommand CreateMessageCommand(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string sql,
        OutboxMessage message)
    {
        var command = new NpgsqlCommand(sql, connection, transaction);
        AddParameter(command, NpgsqlDbType.Varchar, message.Topic);
        AddParameter(command, NpgsqlDbType.Bytea, message.Key);
        AddParameter(command, NpgsqlDbType.Bytea, message.Body);
        AddParameter(command, NpgsqlDbType.Varchar, message.Headers.ToJson());
        AddParameter(command, NpgsqlDbType.Integer, message.Partition);
        AddParameter(command, NpgsqlDbType.Varchar, message.ProducerKey);
        AddParameter(command, NpgsqlDbType.Text, WalMessagePrefix);
        return command;
    }

    private static void AddParameter(NpgsqlCommand command, NpgsqlDbType type, object? value) =>
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = type, Value = value ?? DBNull.Value });

    private static void ThrowIfInvalid(string? issue, string paramName)
    {
        if (issue is not null)
        {
            throw new ArgumentException(issue, paramName);
        }
    }
}
