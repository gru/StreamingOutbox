using CdcOutbox.Core.Replication;
using Npgsql;
using Shouldly;
using Xunit;

namespace CdcOutbox.UnitTests;

public sealed class OutboxSlotReaderTests
{
    [Fact]
    public void FindReadingIssue_SlotBusy_TransientWithSqlState()
    {
        var issue = OutboxSlotReader.FindReadingIssue(new PostgresException(
            "replication slot is active for PID", "ERROR", "ERROR", "55006"));

        issue.IsTerminal.ShouldBeFalse();
        issue.Description.ShouldContain("55006");
    }

    [Fact]
    public void FindReadingIssue_SlotMissing_TransientAndForbidsRecreation()
    {
        var issue = OutboxSlotReader.FindReadingIssue(new PostgresException(
            "replication slot does not exist", "ERROR", "ERROR", PostgresErrorCodes.UndefinedObject));

        issue.IsTerminal.ShouldBeFalse();
        issue.Kind.ShouldBe(ReadingIssueKind.SlotMissing);
        issue.Description.ShouldContain("42704");
        issue.Description.ShouldContain("пересоздание");
        issue.Description.ShouldContain("Продолжаю попытки");
    }

    [Fact]
    public void FindReadingIssue_SlotInvalidated_Terminal()
    {
        var issue = OutboxSlotReader.FindReadingIssue(new PostgresException(
            "logical replication slot \"outbox_slot\" has been invalidated due to WAL removal",
            "ERROR", "ERROR", PostgresErrorCodes.ObjectNotInPrerequisiteState));

        issue.IsTerminal.ShouldBeTrue();
        issue.Kind.ShouldBe(ReadingIssueKind.SlotInvalidated);
        issue.Description.ShouldContain("инвалидирован");
    }

    [Fact]
    public void FindReadingIssue_CanNoLongerGetChanges_SlotInvalidated()
    {
        var issue = OutboxSlotReader.FindReadingIssue(new PostgresException(
            "can no longer get changes from replication slot \"outbox_slot\"",
            "ERROR", "ERROR", PostgresErrorCodes.ObjectNotInPrerequisiteState));

        issue.IsTerminal.ShouldBeTrue();
        issue.Kind.ShouldBe(ReadingIssueKind.SlotInvalidated);
    }

    [Fact]
    public void FindReadingIssue_SlotInvalidationMessageCaseInsensitive_Terminal()
    {
        var issue = OutboxSlotReader.FindReadingIssue(new PostgresException(
            "slot was Invalidated", "ERROR", "ERROR", "XX000"));

        issue.IsTerminal.ShouldBeTrue();
    }

    [Fact]
    public void FindReadingIssue_OtherPostgresError_TransientWithSqlState()
    {
        var issue = OutboxSlotReader.FindReadingIssue(new PostgresException(
            "boom", "ERROR", "ERROR", "42P01"));

        issue.IsTerminal.ShouldBeFalse();
        issue.Description.ShouldContain("42P01");
    }

    [Fact]
    public void FindReadingIssue_ReadOnly_NamesNodeState()
    {
        var issue = OutboxSlotReader.FindReadingIssue(new PostgresException(
            "cannot execute START_REPLICATION in a read-only transaction", "ERROR", "ERROR",
            PostgresErrorCodes.ReadOnlySqlTransaction));

        issue.IsTerminal.ShouldBeFalse();
        issue.Description.ShouldContain("25006");
    }

    [Fact]
    public void FindReadingIssue_NpgsqlException_Network()
    {
        OutboxSlotReader.FindReadingIssue(new NpgsqlException("socket closed"))
            .Description.ShouldContain("сетевая");
    }

    [Fact]
    public void FindReadingIssue_IoException_Network()
    {
        OutboxSlotReader.FindReadingIssue(new IOException("connection reset"))
            .Description.ShouldContain("сетевая");
    }

    [Fact]
    public void FindReadingIssue_UnexpectedFrameworkErrors_FallBackToGenericText()
    {
        // ошибки формата кадра перехватываются читателем на месте — до классификации не доходят
        var formatIssue = OutboxSlotReader.FindReadingIssue(new FormatException("Обрыв кадра OBX при чтении поля topic"));
        formatIssue.IsTerminal.ShouldBeFalse();
        formatIssue.Description.ShouldContain("Неожиданная");

        var stateIssue = OutboxSlotReader.FindReadingIssue(
            new InvalidOperationException("Кадр OBX не соответствует контракту"));
        stateIssue.IsTerminal.ShouldBeFalse();
        stateIssue.Description.ShouldContain("Неожиданная");
    }

    [Fact]
    public void FindReadingIssue_Unexpected_FallsBackToGenericText()
    {
        var issue = OutboxSlotReader.FindReadingIssue(new ArithmeticException("boom"));

        issue.IsTerminal.ShouldBeFalse();
        issue.Description.ShouldContain("Неожиданная");
    }

    [Theory]
    [InlineData(1, "outbox", true)]
    [InlineData(0, "outbox", false)]
    [InlineData(1, "OUTBOX", false)]
    [InlineData(1, "outbox-legacy", false)]
    [InlineData(1, "outbox-heartbeat-outbox_slot", false)]
    public void IsOutboxFrame_OnlyTransactionalMessageWithOutboxPrefix(byte flags, string prefix, bool expected)
    {
        OutboxSlotReader.IsOutboxFrame(flags, prefix, "outbox").ShouldBe(expected);
    }

    [Theory]
    [InlineData(1, "outbox-heartbeat-outbox_slot", true)]
    [InlineData(0, "outbox-heartbeat-outbox_slot", false)]
    [InlineData(1, "outbox-heartbeat-other_slot", false)]
    [InlineData(1, "outbox", false)]
    public void IsHeartbeat_OnlyTransactionalMessageOfOwnSlot(byte flags, string prefix, bool expected)
    {
        OutboxSlotReader.IsHeartbeat(flags, prefix, "outbox-heartbeat-outbox_slot").ShouldBe(expected);
    }
}
