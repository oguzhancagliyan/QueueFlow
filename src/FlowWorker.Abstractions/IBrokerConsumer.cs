namespace FlowWorker.Abstractions;

/// <summary>
/// Represents a low level broker consumer that continuously yields messages.
/// </summary>
/// <typeparam name="TMessage">Type of the message payload produced by the broker.</typeparam>
public interface IBrokerConsumer<TMessage> : IAsyncDisposable
{
    /// <summary>
    /// Streams messages from the broker until cancellation is requested.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token provided by the host.</param>
    /// <returns>An asynchronous stream of broker messages.</returns>
    IAsyncEnumerable<BrokerMessage<TMessage>> ReadAllAsync(CancellationToken cancellationToken);
}
