using System.Text.Json;
using Confluent.Kafka;
using FlowWorker.Abstractions;

namespace FlowWorker.Kafka;

/// <summary>
/// Configuration for the Kafka consumer.
/// </summary>
/// <typeparam name="TMessage">Type of the message payload.</typeparam>
public sealed class KafkaConsumerOptions<TMessage>
{
    private Func<ConsumeResult<byte[], byte[]>, TMessage>? _messageFactory;

    /// <summary>
    /// Gets or sets the Kafka bootstrap servers.
    /// </summary>
    public string BootstrapServers { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the topic to consume.
    /// </summary>
    public string Topic { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the consumer group identifier.
    /// </summary>
    public string GroupId { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the Kafka client identifier. When not provided a random identifier is generated.
    /// </summary>
    public string? ClientId { get; set; }

    /// <summary>
    /// Gets or sets the offset reset strategy.
    /// </summary>
    public AutoOffsetReset AutoOffsetReset { get; set; } = AutoOffsetReset.Earliest;

    /// <summary>
    /// Gets or sets an optional delegate to configure the consumer configuration.
    /// </summary>
    public Action<ConsumerConfig>? ConfigureConsumerConfig { get; set; }

    /// <summary>
    /// Gets or sets the JSON serialization options used by the default deserializer.
    /// </summary>
    public JsonSerializerOptions? JsonSerializerOptions { get; set; }

    /// <summary>
    /// Sets a delegate responsible for converting Kafka messages into <typeparamref name="TMessage"/> instances.
    /// </summary>
    public void SetMessageFactory(Func<ConsumeResult<byte[], byte[]>, TMessage> factory)
    {
        _messageFactory = factory ?? throw new ArgumentNullException(nameof(factory));
    }

    internal TMessage Deserialize(ConsumeResult<byte[], byte[]> result)
    {
        if (_messageFactory is { } factory)
        {
            return factory(result);
        }

        if (result.Message?.Value is null)
        {
            throw new InvalidOperationException("Kafka message payload was null.");
        }

        return JsonSerializer.Deserialize<TMessage>(result.Message.Value.Span, JsonSerializerOptions)
            ?? throw new InvalidOperationException("Kafka message payload could not be deserialized.");
    }

    internal void Validate()
    {
        if (string.IsNullOrWhiteSpace(BootstrapServers))
        {
            throw new InvalidOperationException("Kafka BootstrapServers must be configured.");
        }

        if (string.IsNullOrWhiteSpace(Topic))
        {
            throw new InvalidOperationException("Kafka Topic must be configured.");
        }

        if (string.IsNullOrWhiteSpace(GroupId))
        {
            throw new InvalidOperationException("Kafka GroupId must be configured.");
        }
    }
}
