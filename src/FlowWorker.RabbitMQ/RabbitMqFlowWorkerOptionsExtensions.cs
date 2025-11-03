using FlowWorker.Abstractions;

namespace FlowWorker.RabbitMQ;

/// <summary>
/// Helper extensions for RabbitMQ configuration.
/// </summary>
public static class RabbitMqFlowWorkerOptionsExtensions
{
    /// <summary>
    /// Configures the FlowWorker pipeline to consume from RabbitMQ.
    /// </summary>
    public static FlowWorkerOptions<TMessage> ConfigureRabbitMq<TMessage>(
        this FlowWorkerOptions<TMessage> options,
        Action<RabbitMqConsumerOptions<TMessage>> configure)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(configure);

        options.Broker = BrokerType.RabbitMq;

        var rabbitOptions = new RabbitMqConsumerOptions<TMessage>();
        configure(rabbitOptions);
        options.SetBrokerOptions(rabbitOptions);
        return options;
    }
}
