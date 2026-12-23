using CdcOutbox.Migrations;
using DbUp.Engine.Output;

var connectionString = Environment.GetEnvironmentVariable("CDCOUTBOX__POSTGRES__CONNECTIONSTRING")
    ?? throw new InvalidOperationException("CDCOUTBOX__POSTGRES__CONNECTIONSTRING не задан.");
var publicationName = Environment.GetEnvironmentVariable("CDCOUTBOX__REPLICATION__PUBLICATIONNAME");

var result = CdcOutboxMigrator.Upgrade(connectionString, publicationName, new ConsoleUpgradeLog());
if (!result.Successful)
{
    Console.Error.WriteLine($"Миграции не применены: {result.Error?.Message}");
    return 1;
}

Console.WriteLine($"Миграции применены, выполнено скриптов: {result.Scripts.Count()}.");
return 0;
