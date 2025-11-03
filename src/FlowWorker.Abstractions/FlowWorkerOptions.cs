namespace FlowWorker.Abstractions;

/// <summary>
/// Base configuration for the FlowWorker pipeline.
/// </summary>
/// <typeparam name="TMessage">Type of the message handled by the worker.</typeparam>
public class FlowWorkerOptions<TMessage>
{
    private readonly Dictionary<Type, object> _brokerOptions = new();

    /// <summary>
    /// Gets or sets the broker used to consume messages.
    /// </summary>
    public BrokerType Broker { get; set; }

    /// <summary>
    /// Gets or sets the number of concurrent workers that process messages.
    /// </summary>
    public int WorkerCount { get; set; } = Environment.ProcessorCount;

    /// <summary>
    /// Gets or sets the maximum number of messages that can be buffered between the broker and the workers.
    /// </summary>
    public int PrefetchCount { get; set; } = 100;

    /// <summary>
    /// Gets or sets the commit mode to use when supported by the broker.
    /// </summary>
    public CommitMode CommitMode { get; set; } = CommitMode.Auto;

    /// <summary>
    /// Gets or sets the optional delegate invoked when a worker throws an unhandled exception.
    /// </summary>
    public Func<Exception, CancellationToken, Task>? ErrorHandler { get; set; }

    /// <summary>
    /// Registers broker specific options.
    /// </summary>
    public void SetBrokerOptions<TOptions>(TOptions options) where TOptions : class
    {
        ArgumentNullException.ThrowIfNull(options);
        _brokerOptions[typeof(TOptions)] = options;
    }

    /// <summary>
    /// Attempts to resolve broker specific options.
    /// </summary>
    public bool TryGetBrokerOptions<TOptions>(out TOptions? options) where TOptions : class
    {
        if (_brokerOptions.TryGetValue(typeof(TOptions), out var value))
        {
            options = (TOptions)value;
            return true;
        }

        options = null;
        return false;
    }

    /// <summary>
    /// Gets broker specific options or throws when they are not registered.
    /// </summary>
    public TOptions GetBrokerOptions<TOptions>() where TOptions : class
    {
        if (!TryGetBrokerOptions<TOptions>(out var options) || options is null)
        {
            throw new InvalidOperationException($"Broker options '{typeof(TOptions).Name}' were not configured.");
        }

        return options;
    }
}
