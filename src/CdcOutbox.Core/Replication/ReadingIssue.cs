namespace CdcOutbox.Core.Replication;

/// <summary>
/// Классификация ошибки чтения слота: категория сбоя и описание для журнала.
/// </summary>
/// <param name="Kind">Категория сбоя чтения слота.</param>
/// <param name="Description">Описание проблемы для журнала.</param>
internal readonly record struct ReadingIssue(ReadingIssueKind Kind, string Description)
{
    /// <summary>
    /// Признак терминальной ошибки: повторные попытки без восстановления бессмысленны.
    /// </summary>
    public bool IsTerminal => Kind == ReadingIssueKind.SlotInvalidated;
}
