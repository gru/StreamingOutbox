using System.Globalization;
using System.Text;
using Prometheus;

namespace CdcOutbox.IntegrationTests;

internal static class MetricsExport
{
    public static async Task<string> ExportAsync(CollectorRegistry registry)
    {
        using var stream = new MemoryStream();
        await registry.CollectAndExportAsTextAsync(stream);
        return Encoding.UTF8.GetString(stream.ToArray());
    }

    /// <summary>
    /// Прочитать значение серии метрики слота из экспорта; null, если серии нет.
    /// </summary>
    public static double? ReadValue(string text, string metric, string slotName) =>
        ReadValueByPrefix(text, $"{metric}{{slot=\"{slotName}\"}} ");

    /// <summary>
    /// Прочитать значение серии метрики слота с указанной причиной; null, если серии нет.
    /// </summary>
    public static double? ReadValue(string text, string metric, string slotName, string reason) =>
        ReadValueByPrefix(text, $"{metric}{{slot=\"{slotName}\",reason=\"{reason}\"}} ");

    private static double? ReadValueByPrefix(string text, string prefix)
    {
        foreach (var line in text.Split('\n'))
        {
            if (line.StartsWith(prefix, StringComparison.Ordinal)
                && double.TryParse(line[prefix.Length..].Trim(), CultureInfo.InvariantCulture, out var value))
            {
                return value;
            }
        }

        return null;
    }
}
