namespace FlowWorker.Abstractions;

/// <summary>
/// Represents the acknowledgement behaviour for brokers that support offset commits.
/// </summary>
public enum CommitMode
{
    Auto,
    Manual
}
