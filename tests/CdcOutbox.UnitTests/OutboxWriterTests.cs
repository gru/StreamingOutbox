using System.Transactions;
using CdcOutbox.Writer;
using Npgsql;
using Shouldly;
using Xunit;

namespace CdcOutbox.UnitTests;

public sealed class OutboxWriterTests
{
    private const string Prefix = "it_obx";

    // соединение не открывается: адрес и порт не используются
    private const string UnopenedConnectionString = "Host=127.0.0.1;Port=1;Database=outbox;Username=postgres";

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void Constructor_MissingPrefix_ThrowsArgumentException(string? prefix)
    {
        Should.Throw<ArgumentException>(() => new OutboxWriter(prefix!));
    }

    [Fact]
    public void Constructor_PrefixWithSurroundingSpaces_IsTrimmed()
    {
        new OutboxWriter($" {Prefix} ").WalMessagePrefix.ShouldBe(Prefix);
    }

    [Fact]
    public async Task EmitMessageAsync_MissingTransaction_ThrowsArgumentNullException()
    {
        var writer = new OutboxWriter(Prefix);

        await Should.ThrowAsync<ArgumentNullException>(
            () => writer.EmitMessageAsync((NpgsqlTransaction)null!, CreateMessage()));
    }

    [Fact]
    public async Task PublishMessageAsync_MissingTransaction_ThrowsArgumentNullException()
    {
        var writer = new OutboxWriter(Prefix);

        await Should.ThrowAsync<ArgumentNullException>(
            () => writer.PublishMessageAsync((NpgsqlTransaction)null!, CreateMessage()));
    }

    [Fact]
    public async Task EmitFrameAsync_MissingMessages_ThrowsArgumentNullException()
    {
        var writer = new OutboxWriter(Prefix);

        await Should.ThrowAsync<ArgumentNullException>(() => writer.EmitFrameAsync((NpgsqlTransaction)null!, null!));
    }

    [Fact]
    public async Task EmitMessageAsync_InvalidMessage_ThrowsBeforeTransactionIsUsed()
    {
        var writer = new OutboxWriter(Prefix);
        NpgsqlTransaction noTransaction = null!;

        var missingTopic = await Should.ThrowAsync<ArgumentException>(
            () => writer.EmitMessageAsync(noTransaction, new OutboxMessage { Topic = " " }));
        missingTopic.Message.ShouldContain("Топик");

        // идентификатор присваивает база данных — заданный отправителем отвергается
        var senderId = await Should.ThrowAsync<ArgumentException>(
            () => writer.EmitMessageAsync(noTransaction, new OutboxMessage { Id = 5, Topic = "orders.events" }));
        senderId.Message.ShouldContain("база данных");
    }

    [Fact]
    public async Task PublishMessageAsync_MessageWithSenderId_ThrowsBeforeTransactionIsUsed()
    {
        var writer = new OutboxWriter(Prefix);
        NpgsqlTransaction noTransaction = null!;

        await Should.ThrowAsync<ArgumentException>(
            () => writer.PublishMessageAsync(noTransaction, new OutboxMessage { Id = 5, Topic = "orders.events" }));
    }

    [Fact]
    public async Task EmitFrameAsync_InvalidBatch_ThrowsBeforeTransactionIsUsed()
    {
        var writer = new OutboxWriter(Prefix);
        NpgsqlTransaction noTransaction = null!;

        // идентификатор задаёт отправитель — незаданный отвергается
        await Should.ThrowAsync<ArgumentException>(
            () => writer.EmitFrameAsync(noTransaction, [new OutboxMessage { Topic = "orders.events" }]));

        // идентификаторы в кадре уникальны
        await Should.ThrowAsync<ArgumentException>(
            () => writer.EmitFrameAsync(
                noTransaction,
                [new OutboxMessage { Id = 1, Topic = "t" }, new OutboxMessage { Id = 1, Topic = "t" }]));

        await Should.ThrowAsync<ArgumentException>(() => writer.EmitFrameAsync(noTransaction, []));
    }

    [Fact]
    public async Task EmitMessageAsync_NoAmbientTransaction_ThrowsInvalidOperationException()
    {
        var writer = new OutboxWriter(Prefix);
        await using var connection = new NpgsqlConnection(UnopenedConnectionString);

        var failure = await Should.ThrowAsync<InvalidOperationException>(
            () => writer.EmitMessageAsync(connection, CreateMessage()));
        failure.Message.ShouldBe("Ambient-транзакция отсутствует.");

        await Should.ThrowAsync<InvalidOperationException>(() => writer.PublishMessageAsync(connection, CreateMessage()));
        await Should.ThrowAsync<InvalidOperationException>(
            () => writer.EmitFrameAsync(connection, [CreateMessage(1)]));
    }

    [Fact]
    public async Task EmitMessageAsync_InvalidMessage_ThrowsBeforeAmbientTransactionIsChecked()
    {
        var writer = new OutboxWriter(Prefix);
        NpgsqlConnection noConnection = null!;

        var failure = await Should.ThrowAsync<ArgumentException>(
            () => writer.EmitMessageAsync(noConnection, new OutboxMessage { Topic = " " }));
        failure.Message.ShouldContain("Топик");

        await Should.ThrowAsync<ArgumentException>(
            () => writer.PublishMessageAsync(noConnection, new OutboxMessage { Id = 5, Topic = "orders.events" }));
        await Should.ThrowAsync<ArgumentException>(
            () => writer.EmitFrameAsync(noConnection, [new OutboxMessage { Topic = "orders.events" }]));
    }

    [Fact]
    public async Task EmitMessageAsync_AmbientTransactionWithoutOpenConnection_ThrowsInvalidOperationException()
    {
        var writer = new OutboxWriter(Prefix);
        await using var connection = new NpgsqlConnection(UnopenedConnectionString);
        using var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);

        // ambient-транзакция есть: помощник доходит до enlistment, которому нужно открытое соединение
        await Should.ThrowAsync<InvalidOperationException>(() => writer.EmitMessageAsync(connection, CreateMessage()));
    }

    private static OutboxMessage CreateMessage(long id = 0) => new() { Id = id, Topic = "orders.events" };
}
