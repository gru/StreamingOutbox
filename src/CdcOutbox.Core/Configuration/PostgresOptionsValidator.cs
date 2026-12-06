using Microsoft.Extensions.Options;

namespace CdcOutbox.Core.Configuration;

/// <summary>
/// Валидатор строки подключения к PostgreSQL.
/// </summary>
public sealed class PostgresOptionsValidator : IValidateOptions<PostgresOptions>
{
    /// <inheritdoc />
    public ValidateOptionsResult Validate(string? name, PostgresOptions options)
    {
        var issue = PostgresOptions.FindConnectionIssue(options.ConnectionString);
        return issue is null
            ? ValidateOptionsResult.Success
            : ValidateOptionsResult.Fail(issue);
    }
}
