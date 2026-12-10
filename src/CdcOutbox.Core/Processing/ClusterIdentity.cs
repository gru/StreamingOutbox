namespace CdcOutbox.Core.Processing;

/// <summary>
/// Идентификатор кластера PostgreSQL и ветка WAL (timeline) primary.
/// </summary>
public sealed record ClusterIdentity(long SystemIdentifier, int Timeline);
