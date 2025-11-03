using Amazon.SQS;
using FlowWorker.Abstractions;
using Microsoft.Extensions.Logging;

namespace FlowWorker.SQS;

/// <summary>
/// Creates SQS broker consumers.
/// </summary>
public sealed class SqsConsumerFactory : IBrokerConsumerFactory
{
    private readonly ILoggerFactory _loggerFactory;

    public SqsConsumerFactory(ILoggerFactory loggerFactory)
    {
        _loggerFactory = loggerFactory;
    }

    public BrokerType BrokerType => BrokerType.Sqs;

    public IBrokerConsumer<TMessage> CreateConsumer<TMessage>(FlowWorkerOptions<TMessage> options, IServiceProvider serviceProvider)
    {
        var sqsOptions = options.GetBrokerOptions<SqsConsumerOptions<TMessage>>();

        var (client, ownsClient) = CreateClient(serviceProvider, sqsOptions);
        var logger = _loggerFactory.CreateLogger<SqsBrokerConsumer<TMessage>>();
        return new SqsBrokerConsumer<TMessage>(sqsOptions, client, ownsClient, logger);
    }

    private static (IAmazonSQS Client, bool OwnsClient) CreateClient<TMessage>(IServiceProvider serviceProvider, SqsConsumerOptions<TMessage> options)
    {
        if (options.ClientFactory is { } factory)
        {
            return (factory(serviceProvider), false);
        }

        IAmazonSQS client;
        if (options.Credentials is not null && options.Region is not null)
        {
            client = new AmazonSQSClient(options.Credentials, options.Region);
        }
        else if (options.Credentials is not null)
        {
            client = new AmazonSQSClient(options.Credentials);
        }
        else if (options.Region is not null)
        {
            client = new AmazonSQSClient(options.Region);
        }
        else
        {
            client = new AmazonSQSClient();
        }

        return (client, true);
    }
}
