using CdcOutbox.Writer;
using Shouldly;
using Xunit;

namespace CdcOutbox.UnitTests;

public sealed class OutboxMessageValidatorTests
{
    [Fact]
    public void FindIssue_DatabaseAssignedId_ValidMessageHasNoIssue()
    {
        OutboxMessageValidator.FindIssue(new OutboxMessage { Topic = "orders.events" }, clientAssignedId: false).ShouldBeNull();
    }

    [Fact]
    public void FindIssue_ClientAssignedId_ValidMessageHasNoIssue()
    {
        var message = new OutboxMessage { Id = 7, Topic = "orders.events", Partition = 0 };

        OutboxMessageValidator.FindIssue(message, clientAssignedId: true).ShouldBeNull();
    }

    [Theory]
    [InlineData(1L)]
    [InlineData(-1L)]
    public void FindIssue_DatabaseAssignedId_RejectsAnySenderId(long id)
    {
        var issue = OutboxMessageValidator.FindIssue(new OutboxMessage { Id = id, Topic = "t" }, clientAssignedId: false);

        issue.ShouldNotBeNull();
        issue!.ShouldContain("база данных");
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(-1L)]
    public void FindIssue_ClientAssignedId_RejectsNonPositiveId(long id)
    {
        var issue = OutboxMessageValidator.FindIssue(new OutboxMessage { Id = id, Topic = "t" }, clientAssignedId: true);

        issue.ShouldNotBeNull();
        issue!.ShouldContain("положительным");
    }

    [Theory]
    [InlineData(null, "Топик")]
    [InlineData("", "Топик")]
    [InlineData("   ", "Топик")]
    public void FindIssue_MissingTopic_ReportsTopicIssue(string? topic, string expected)
    {
        var issue = OutboxMessageValidator.FindIssue(new OutboxMessage { Topic = topic! }, clientAssignedId: true);

        issue.ShouldNotBeNull();
        issue!.ShouldContain(expected);
    }

    [Fact]
    public void FindIssue_NullMessage_ReportsIssue()
    {
        OutboxMessageValidator.FindIssue(null, clientAssignedId: false).ShouldBe("Сообщение не задано.");
    }

    [Fact]
    public void FindIssue_MissingPayloadParts_ReportsEachIssue()
    {
        var noKey = OutboxMessageValidator.FindIssue(new OutboxMessage { Topic = "t", Key = null! }, clientAssignedId: false);
        var noBody = OutboxMessageValidator.FindIssue(new OutboxMessage { Topic = "t", Body = null! }, clientAssignedId: false);
        var noHeaders = OutboxMessageValidator.FindIssue(new OutboxMessage { Topic = "t", Headers = null! }, clientAssignedId: false);

        noKey.ShouldNotBeNull();
        noKey!.ShouldContain("Ключ");
        noBody.ShouldNotBeNull();
        noBody!.ShouldContain("Тело");
        noHeaders.ShouldNotBeNull();
        noHeaders!.ShouldContain("Заголовки");
    }

    [Fact]
    public void FindFrameIssue_ValidBatch_HasNoIssue()
    {
        OutboxMessage[] messages =
        [
            new() { Id = 1, Topic = "t1" },
            new() { Id = 2, Topic = "t2", Partition = 3 },
        ];

        OutboxMessageValidator.FindFrameIssue(messages).ShouldBeNull();
    }

    [Fact]
    public void FindFrameIssue_EmptyOrNullBatch_ReportsIssue()
    {
        OutboxMessageValidator.FindFrameIssue([]).ShouldNotBeNull();
        OutboxMessageValidator.FindFrameIssue(null).ShouldNotBeNull();
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(-5L)]
    public void FindFrameIssue_MessageWithoutValidId_ReportsItsIssue(long id)
    {
        var issue = OutboxMessageValidator.FindFrameIssue([new OutboxMessage { Id = id, Topic = "t" }, new OutboxMessage { Id = 9, Topic = "t" }]);

        issue.ShouldNotBeNull();
        issue!.ShouldContain("положительным");
    }

    [Fact]
    public void FindFrameIssue_DuplicateIds_ReportsIssue()
    {
        OutboxMessage[] messages =
        [
            new() { Id = 1, Topic = "t1" },
            new() { Id = 2, Topic = "t2" },
            new() { Id = 2, Topic = "t3" },
        ];

        OutboxMessageValidator.FindFrameIssue(messages).ShouldBe("Идентификатор сообщения повторяется в кадре: 2.");
    }
}
