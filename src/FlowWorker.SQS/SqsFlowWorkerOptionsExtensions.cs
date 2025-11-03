using FlowWorker.Abstractions;

namespace FlowWorker.SQS;

/// <summary>
/// Helper extensions for configuring AWS SQS.
/// </summary>
public static class SqsFlowWorkerOptionsExtensions
{
    /// <summary>
    /// Configures the FlowWorker pipeline to consume from SQS.
    /// </summary>
    public static FlowWorkerOptions<TMessage> ConfigureSqs<TMessage>(
        this FlowWorkerOptions<TMessage> options,
        Action<SqsConsumerOptions<TMessage>> configure)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(configure);

        options.Broker = BrokerType.Sqs;

        var sqsOptions = new SqsConsumerOptions<TMessage>();
        configure(sqsOptions);
        sqsOptions.Validate();

        options.SetBrokerOptions(sqsOptions);
        return options;
    }
}
