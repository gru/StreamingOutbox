using CdcOutbox.Core.Kafka;
using CdcOutbox.Core.Replication;
using Confluent.Kafka;
using Shouldly;
using Xunit;

namespace CdcOutbox.UnitTests;

public sealed class StartupChecksTests
{
    [Fact]
    public void FindExistingSlotIssue_PluginMismatch_NamesSlotAndExpectedPlugin()
    {
        var issue = OutboxSlotProvisioner.FindExistingSlotIssue("outbox_slot", "test_decoding");

        issue.ShouldNotBeNull();
        issue.ShouldContain("outbox_slot");
        issue.ShouldContain("pgoutput");
        issue.ShouldContain("test_decoding");
    }

    [Fact]
    public void FindExistingSlotIssue_PluginEmpty_NamesSlot()
    {
        var issue = OutboxSlotProvisioner.FindExistingSlotIssue("outbox_slot", null);

        issue.ShouldNotBeNull();
        issue.ShouldContain("outbox_slot");
    }

    [Fact]
    public void FindExistingSlotIssue_PgoutputSlot_ReturnsNull()
    {
        OutboxSlotProvisioner.FindExistingSlotIssue("outbox_slot", "pgoutput").ShouldBeNull();
    }

    [Fact]
    public void FindSlotFailoverWarning_TurnedOff_NamesSlotAndConsequence()
    {
        var warning = OutboxSlotProvisioner.FindSlotFailoverWarning("outbox_slot", false);

        warning.ShouldNotBeNull();
        warning.ShouldContain("outbox_slot");
        warning.ShouldContain("promotion");
    }

    [Fact]
    public void FindSlotFailoverWarning_FlagUnknown_ReturnsWarning()
    {
        OutboxSlotProvisioner.FindSlotFailoverWarning("outbox_slot", null).ShouldNotBeNull();
    }

    [Fact]
    public void FindSlotFailoverWarning_TurnedOn_ReturnsNull()
    {
        OutboxSlotProvisioner.FindSlotFailoverWarning("outbox_slot", true).ShouldBeNull();
    }

    [Fact]
    public void MapSlotCreationIssue_WalLevelError_HintsClusterDecodingConfiguration()
    {
        var issue = OutboxSlotProvisioner.MapSlotCreationIssue(
            "55000", "logical decoding requires \"wal_level\" >= \"logical\"");

        issue.ShouldNotBeNull();
        issue.ShouldContain("wal_level");
    }

    [Fact]
    public void MapSlotCreationIssue_WalLevelErrorIsCaseInsensitive()
    {
        var issue = OutboxSlotProvisioner.MapSlotCreationIssue(
            "55000", "LOGICAL DECODING REQUIRES WAL_LEVEL >= LOGICAL");

        issue.ShouldNotBeNull();
        issue.ShouldContain("wal_level");
    }

    [Fact]
    public void MapSlotCreationIssue_DuplicateSlot_ReturnsNull()
    {
        OutboxSlotProvisioner.MapSlotCreationIssue(
            "42710", "replication slot \"outbox_slot\" already exists").ShouldBeNull();
    }

    [Fact]
    public void MapSlotCreationIssue_UnrecognizedStateOrMessage_ReturnsNull()
    {
        OutboxSlotProvisioner.MapSlotCreationIssue(
            "55000", "something unrelated").ShouldBeNull();
        OutboxSlotProvisioner.MapSlotCreationIssue(
            "42P13", "invalid parameter").ShouldBeNull();
        OutboxSlotProvisioner.MapSlotCreationIssue(
            null, "logical decoding requires wal_level >= logical").ShouldBeNull();
    }

    [Fact]
    public void FindPublicationIssue_MissingPublication_NamesPublicationAndEmptyPublicationHint()
    {
        var issue = PublicationVerifier.FindPublicationIssue(false, "outbox_wal_publication");

        issue.ShouldNotBeNull();
        issue.ShouldContain("outbox_wal_publication");
        issue.ShouldContain("CREATE PUBLICATION outbox_wal_publication");
        issue.ShouldContain("пустую publication");
    }

    [Fact]
    public void FindPublicationIssue_ExistingPublication_ReturnsNull()
    {
        PublicationVerifier.FindPublicationIssue(true, "outbox_wal_publication").ShouldBeNull();
    }

    [Fact]
    public void FindTopicIssue_TopicPresent_ReturnsNull()
    {
        var metadata = ClusterMetadata("outbox.events", "cdc-checkpoints");

        CheckpointTopicVerifier.FindTopicIssue(metadata, "cdc-checkpoints").ShouldBeNull();
    }

    [Fact]
    public void FindTopicIssue_TopicAbsent_NamesTopicAndRemedy()
    {
        var metadata = ClusterMetadata("outbox.events");

        var issue = CheckpointTopicVerifier.FindTopicIssue(metadata, "cdc-checkpoints");

        issue.ShouldNotBeNull();
        issue.ShouldContain("cdc-checkpoints");
        issue.ShouldContain("создай");
    }

    [Fact]
    public void FindTopicIssue_MultiplePartitions_ExplainsArbitration()
    {
        var metadata = ClusterMetadata(3, "cdc-checkpoints");

        var issue = CheckpointTopicVerifier.FindTopicIssue(metadata, "cdc-checkpoints");

        issue.ShouldNotBeNull();
        issue.ShouldContain("3");
        issue.ShouldContain("Active-Passive");
        issue.ShouldContain("1");
    }

    private static Metadata ClusterMetadata(params string[] topics) => ClusterMetadata(1, topics);

    private static Metadata ClusterMetadata(int partitionCount, params string[] topics)
    {
        var partitions = Enumerable.Range(0, partitionCount)
            .Select(id => new PartitionMetadata(id, 1, Array.Empty<int>(), Array.Empty<int>(), new Error(ErrorCode.NoError)))
            .ToList();
        var topicMetadata = topics
            .Select(topic => new TopicMetadata(topic, partitions, new Error(ErrorCode.NoError)))
            .ToList();
        return new Metadata(
            new List<BrokerMetadata> { new(1, "kafka1", 9092) },
            topicMetadata,
            1,
            "kafka1");
    }
}
