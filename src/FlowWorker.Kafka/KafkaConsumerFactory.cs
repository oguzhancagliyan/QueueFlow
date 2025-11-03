using FlowWorker.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace FlowWorker.Kafka;

/// <summary>
/// Factory responsible for building Kafka consumers.
/// </summary>
public sealed class KafkaConsumerFactory : IBrokerConsumerFactory
{
    private readonly ILoggerFactory _loggerFactory;

    public KafkaConsumerFactory(ILoggerFactory loggerFactory)
    {
        _loggerFactory = loggerFactory;
    }

    public BrokerType BrokerType => BrokerType.Kafka;

    public IBrokerConsumer<TMessage> CreateConsumer<TMessage>(FlowWorkerOptions<TMessage> options, IServiceProvider serviceProvider)
    {
        var kafkaOptions = options.GetBrokerOptions<KafkaConsumerOptions<TMessage>>();
        var logger = _loggerFactory.CreateLogger<KafkaBrokerConsumer<TMessage>>();
        return new KafkaBrokerConsumer<TMessage>(options, kafkaOptions, logger);
    }
}
