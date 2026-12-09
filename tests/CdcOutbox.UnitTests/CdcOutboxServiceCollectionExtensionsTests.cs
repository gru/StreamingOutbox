using CdcOutbox.Core;
using CdcOutbox.Core.Configuration;
using CdcOutbox.Core.Partitions;
using CdcOutbox.Core.Processing;
using CdcOutbox.Core.Redundancy;
using CdcOutbox.Core.Replication;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Shouldly;
using Xunit;

namespace CdcOutbox.UnitTests;

public sealed class CdcOutboxServiceCollectionExtensionsTests
{
    [Fact]
    public async Task AddCdcOutbox_ResolvesLeadershipArbiter_WithSlotOptions()
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["CdcOutbox:Postgres:ConnectionString"] = "Host=pg;Database=outbox;Username=sys_replication",
                ["CdcOutbox:Replication:SlotName"] = "it_slot",
                ["CdcOutbox:Replication:PublicationName"] = "it_publication",
                ["CdcOutbox:Kafka:BootstrapServers"] = "kafka:9092",
            })
            .Build();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCdcOutbox(configuration);
        await using var provider = services.BuildServiceProvider();

        // арбитр — hosted-сервис: резолвится из контейнера вместе с зависимостью
        // IOptions<ReplicationOptions> — имя слота, основа контрольной группы
        provider.GetServices<IHostedService>().OfType<LeadershipArbiter>().ShouldHaveSingleItem();
        provider.GetRequiredService<IOptions<ReplicationOptions>>().Value.SlotName.ShouldBe("it_slot");
        provider.GetRequiredService<IOptions<PartitionOptions>>().Value.Enabled.ShouldBeFalse();
        provider.GetRequiredService<IOutboxSlotCatalog>().ShouldBeOfType<OutboxSlotProvisioner>();
        provider.GetRequiredService<IPartitionRegistryClient>().ShouldBeOfType<PartitionRegistryClient>();

        await using var scope = provider.CreateAsyncScope();
        scope.ServiceProvider.GetRequiredService<OutboxPartitionMaintenanceWorker>().ShouldNotBeNull();
        scope.ServiceProvider.GetRequiredService<PartitionRecoveryService>().ShouldNotBeNull();
        scope.ServiceProvider.GetRequiredService<IOutboxStartupChecks>().ShouldBeOfType<OutboxStartupChecks>();
        scope.ServiceProvider.GetRequiredService<OutboxProcessor>().ShouldNotBeNull();
    }
}
