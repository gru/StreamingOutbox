using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Replication;
using Microsoft.Extensions.Logging;
using Shouldly;
using Xunit;

namespace CdcOutbox.IntegrationTests;

[Collection("integration")]
public sealed class PublicationVerifierTests(IntegrationFixture fixture)
{
    [Fact]
    public async Task Verify_MissingPublication_Fails()
    {
        var publicationName = IntegrationFixture.NewName();
        var logger = new RecordingLogger<PublicationVerifier>();

        var error = await Should.ThrowAsync<InvalidOperationException>(
            () => CreateVerifier(publicationName, logger).VerifyAsync(CancellationToken.None));

        error.Message.ShouldContain(publicationName);
        error.Message.ShouldContain("не найдена");
    }

    [Fact]
    public async Task Verify_EmptyPublication_PassesWithoutWarning()
    {
        var publicationName = IntegrationFixture.NewName();
        await fixture.CreateEmptyPublicationAsync(publicationName);
        var logger = new RecordingLogger<PublicationVerifier>();

        await CreateVerifier(publicationName, logger).VerifyAsync(CancellationToken.None);

        logger.Entries.ShouldNotContain(entry => entry.Level == LogLevel.Warning);
        logger.Entries.ShouldContain(entry =>
            entry.Level == LogLevel.Information && entry.Message.Contains(publicationName));
    }

    private PublicationVerifier CreateVerifier(string publicationName, RecordingLogger<PublicationVerifier> logger) =>
        new(
            fixture.BuildOptions<PostgresOptions>(PostgresOptions.ConfigurationSection),
            fixture.BuildOptions<ReplicationOptions>(
                ReplicationOptions.ConfigurationSection,
                (ReplicationOptions.ConfigurationSection + ":SlotName", "it_slot"),
                (ReplicationOptions.ConfigurationSection + ":PublicationName", publicationName)),
            logger);
}
