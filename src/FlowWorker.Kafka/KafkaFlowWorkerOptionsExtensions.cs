using FlowWorker.Abstractions;

namespace FlowWorker.Kafka;

/// <summary>
/// Helper extensions for configuring Kafka within the FlowWorker options.
/// </summary>
public static class KafkaFlowWorkerOptionsExtensions
{
    /// <summary>
    /// Configures the FlowWorker pipeline to consume from Kafka.
    /// </summary>
    public static FlowWorkerOptions<TMessage> ConfigureKafka<TMessage>(
        this FlowWorkerOptions<TMessage> options,
        Action<KafkaConsumerOptions<TMessage>> configure)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(configure);

        options.Broker = BrokerType.Kafka;

        var kafkaOptions = new KafkaConsumerOptions<TMessage>();
        configure(kafkaOptions);
        kafkaOptions.Validate();

        options.SetBrokerOptions(kafkaOptions);
        return options;
    }
}
