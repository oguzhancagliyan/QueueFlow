namespace FlowWorker.Abstractions;

/// <summary>
/// Factory responsible for creating broker specific consumers.
/// </summary>
public interface IBrokerConsumerFactory
{
    /// <summary>
    /// Gets the broker type supported by the factory.
    /// </summary>
    BrokerType BrokerType { get; }

    /// <summary>
    /// Creates a broker consumer for the supplied options.
    /// </summary>
    /// <typeparam name="TMessage">Type of the message to consume.</typeparam>
    /// <param name="options">Resolved FlowWorker options.</param>
    /// <param name="serviceProvider">Current service provider that can be used to resolve dependencies.</param>
    /// <returns>A broker consumer instance.</returns>
    IBrokerConsumer<TMessage> CreateConsumer<TMessage>(FlowWorkerOptions<TMessage> options, IServiceProvider serviceProvider);
}
