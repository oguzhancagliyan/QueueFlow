namespace FlowWorker.Abstractions;

/// <summary>
/// Enumerates the brokers supported by the FlowWorker framework.
/// </summary>
public enum BrokerType
{
    Kafka,
    RabbitMq,
    Sqs
}
