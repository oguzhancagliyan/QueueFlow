using System.Text.Json;
using Amazon;
using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using FlowWorker.Abstractions;

namespace FlowWorker.SQS;

/// <summary>
/// AWS SQS specific configuration.
/// </summary>
/// <typeparam name="TMessage">Type of the message payload.</typeparam>
public sealed class SqsConsumerOptions<TMessage>
{
    private Func<Message, TMessage>? _messageFactory;

    /// <summary>
    /// Gets or sets the SQS queue URL.
    /// </summary>
    public string QueueUrl { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the AWS region endpoint.
    /// </summary>
    public RegionEndpoint? Region { get; set; }

    /// <summary>
    /// Gets or sets the AWS credentials.
    /// </summary>
    public AWSCredentials? Credentials { get; set; }

    /// <summary>
    /// Gets or sets the maximum number of messages to fetch per request.
    /// </summary>
    public int MaxNumberOfMessages { get; set; } = 10;

    /// <summary>
    /// Gets or sets the long polling wait time.
    /// </summary>
    public TimeSpan WaitTime { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Gets or sets the visibility timeout applied when receiving messages.
    /// </summary>
    public TimeSpan? VisibilityTimeout { get; set; }

    /// <summary>
    /// Allows overriding the <see cref="IAmazonSQS"/> client.
    /// </summary>
    public Func<IServiceProvider, IAmazonSQS>? ClientFactory { get; set; }

    /// <summary>
    /// Gets or sets JSON serialization options used by the default deserializer.
    /// </summary>
    public JsonSerializerOptions? JsonSerializerOptions { get; set; }

    /// <summary>
    /// Sets a delegate responsible for converting SQS messages into <typeparamref name="TMessage"/> instances.
    /// </summary>
    public void SetMessageFactory(Func<Message, TMessage> factory)
    {
        _messageFactory = factory ?? throw new ArgumentNullException(nameof(factory));
    }

    internal TMessage Deserialize(Message message)
    {
        if (_messageFactory is { } factory)
        {
            return factory(message);
        }

        return JsonSerializer.Deserialize<TMessage>(message.Body, JsonSerializerOptions)
            ?? throw new InvalidOperationException("SQS message payload could not be deserialized.");
    }

    internal void Validate()
    {
        if (string.IsNullOrWhiteSpace(QueueUrl))
        {
            throw new InvalidOperationException("SQS QueueUrl must be configured.");
        }
    }
}
