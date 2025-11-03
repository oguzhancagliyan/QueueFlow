namespace FlowWorker.Abstractions;

/// <summary>
/// Defines the contract that user code must implement to process messages produced by a broker.
/// </summary>
/// <typeparam name="T">Type of the message payload.</typeparam>
public interface IMessageHandler<T>
{
    /// <summary>
    /// Handles a message instance asynchronously.
    /// </summary>
    /// <param name="message">The message payload.</param>
    /// <param name="cancellationToken">Cancellation token that signals the pipeline is shutting down.</param>
    Task HandleAsync(T message, CancellationToken cancellationToken);
}
