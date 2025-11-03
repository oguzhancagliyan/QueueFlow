namespace FlowWorker.Abstractions;

/// <summary>
/// Represents a message fetched from an external broker together with acknowledgement callbacks.
/// </summary>
/// <typeparam name="T">Type of the payload.</typeparam>
public sealed class BrokerMessage<T>
{
    private readonly Func<CancellationToken, ValueTask>? _acknowledge;
    private readonly Func<Exception?, CancellationToken, ValueTask>? _reject;

    /// <summary>
    /// Creates a new <see cref="BrokerMessage{T}"/> instance.
    /// </summary>
    /// <param name="payload">Message payload.</param>
    /// <param name="acknowledge">Callback invoked when the message has been processed successfully.</param>
    /// <param name="reject">Callback invoked when message processing failed.</param>
    /// <param name="metadata">Optional metadata dictionary propagated from the broker.</param>
    public BrokerMessage(
        T payload,
        Func<CancellationToken, ValueTask>? acknowledge = null,
        Func<Exception?, CancellationToken, ValueTask>? reject = null,
        IReadOnlyDictionary<string, object?>? metadata = null)
    {
        Payload = payload;
        Metadata = metadata ?? new Dictionary<string, object?>();
        _acknowledge = acknowledge;
        _reject = reject;
    }

    /// <summary>
    /// Gets the message payload.
    /// </summary>
    public T Payload { get; }

    /// <summary>
    /// Gets metadata provided by the broker.
    /// </summary>
    public IReadOnlyDictionary<string, object?> Metadata { get; }

    /// <summary>
    /// Acknowledges the message.
    /// </summary>
    public ValueTask AcknowledgeAsync(CancellationToken cancellationToken = default)
        => _acknowledge?.Invoke(cancellationToken) ?? ValueTask.CompletedTask;

    /// <summary>
    /// Rejects the message and optionally propagates the error to the broker specific implementation.
    /// </summary>
    public ValueTask RejectAsync(Exception? exception = null, CancellationToken cancellationToken = default)
        => _reject?.Invoke(exception, cancellationToken) ?? ValueTask.CompletedTask;
}
