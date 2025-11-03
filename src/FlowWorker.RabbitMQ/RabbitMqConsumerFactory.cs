using FlowWorker.Abstractions;
using Microsoft.Extensions.Logging;

namespace FlowWorker.RabbitMQ;

/// <summary>
/// Creates RabbitMQ broker consumers.
/// </summary>
public sealed class RabbitMqConsumerFactory : IBrokerConsumerFactory
{
    private readonly ILoggerFactory _loggerFactory;

    public RabbitMqConsumerFactory(ILoggerFactory loggerFactory)
    {
        _loggerFactory = loggerFactory;
    }

    public BrokerType BrokerType => BrokerType.RabbitMq;

    public IBrokerConsumer<TMessage> CreateConsumer<TMessage>(FlowWorkerOptions<TMessage> options, IServiceProvider serviceProvider)
    {
        var rabbitOptions = options.GetBrokerOptions<RabbitMqConsumerOptions<TMessage>>();
        var logger = _loggerFactory.CreateLogger<RabbitMqBrokerConsumer<TMessage>>();
        return new RabbitMqBrokerConsumer<TMessage>(options, rabbitOptions, logger);
    }
}
