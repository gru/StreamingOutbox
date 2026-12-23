using System.Text.Json;

namespace CdcOutbox.Writer;

/// <summary>
/// Заголовки сообщения: набор строковых значений.
/// </summary>
public sealed class OutboxHeaders
{
    private readonly Dictionary<string, string> _values;

    /// <summary>
    /// Набор без заголовков.
    /// </summary>
    public OutboxHeaders()
        : this(new Dictionary<string, string>(StringComparer.Ordinal))
    {
    }

    private OutboxHeaders(Dictionary<string, string> values)
    {
        _values = values;
    }

    /// <summary>
    /// Пустой набор заголовков.
    /// </summary>
    public static OutboxHeaders Empty { get; } = new(new Dictionary<string, string>(StringComparer.Ordinal));

    /// <summary>
    /// Разобрать заголовки из JSON-объекта строк.
    /// </summary>
    /// <param name="json">Заголовки в формате JSON.</param>
    /// <returns>Набор заголовков.</returns>
    public static OutboxHeaders FromJson(string json)
    {
        ArgumentNullException.ThrowIfNull(json);
        try
        {
            using var document = JsonDocument.Parse(json);
            if (document.RootElement.ValueKind != JsonValueKind.Object)
            {
                throw new FormatException("Заголовки: ожидается JSON-объект строковых значений.");
            }

            var headers = Empty;
            foreach (var property in document.RootElement.EnumerateObject())
            {
                if (property.Value.ValueKind != JsonValueKind.String)
                {
                    throw new FormatException($"Заголовки: значение '{property.Name}' не является строкой.");
                }

                headers = headers.Add(property.Name, property.Value.GetString()!);
            }

            return headers;
        }
        catch (JsonException exception)
        {
            throw new FormatException("Заголовки: ожидается JSON-объект строковых значений.", exception);
        }
    }

    /// <summary>
    /// Добавить заголовок; при повторе имени действует новое значение.
    /// </summary>
    /// <param name="name">Имя заголовка.</param>
    /// <param name="value">Значение заголовка.</param>
    /// <returns>Новый набор заголовков.</returns>
    public OutboxHeaders Add(string name, string value)
    {
        ArgumentNullException.ThrowIfNull(name);
        ArgumentNullException.ThrowIfNull(value);
        return new OutboxHeaders(new Dictionary<string, string>(_values, StringComparer.Ordinal) { [name] = value });
    }

    /// <summary>
    /// Заголовки в формате JSON.
    /// </summary>
    /// <returns>JSON-объект строковых значений.</returns>
    public string ToJson() => JsonSerializer.Serialize(_values);
}
