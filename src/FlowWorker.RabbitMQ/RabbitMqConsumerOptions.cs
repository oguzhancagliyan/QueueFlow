using System.Text.Json;
using FlowWorker.Abstractions;
using RabbitMQ.Client;

namespace FlowWorker.RabbitMQ;

/// <summary>
/// RabbitMQ specific configuration.
/// </summary>
/// <typeparam name="TMessage">Type of the message payload.</typeparam>
public sealed class RabbitMqConsumerOptions<TMessage>
{
    private Func<ReadOnlyMemory<byte>, TMessage>? _messageFactory;

    /// <summary>
    /// Gets or sets the RabbitMQ host name.
    /// </summary>
    public string HostName { get; set; } = "localhost";

    /// <summary>
    /// Gets or sets the RabbitMQ port.
    /// </summary>
    public int Port { get; set; } = AmqpTcpEndpoint.UseDefaultPort;

    /// <summary>
    /// Gets or sets the virtual host.
    /// </summary>
    public string VirtualHost { get; set; } = "/";

    /// <summary>
    /// Gets or sets the username used to authenticate.
    /// </summary>
    public string? UserName { get; set; }

    /// <summary>
    /// Gets or sets the password used to authenticate.
    /// </summary>
    public string? Password { get; set; }

    /// <summary>
    /// Gets or sets the queue to consume from.
    /// </summary>
    public string QueueName { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the exchange to bind to the queue. Optional.
    /// </summary>
    public string? Exchange { get; set; }

    /// <summary>
    /// Gets or sets the routing key to bind to the queue when an exchange is specified.
    /// </summary>
    public string RoutingKey { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets an optional delegate to configure the connection factory.
    /// </summary>
    public Action<ConnectionFactory>? ConfigureConnectionFactory { get; set; }

    /// <summary>
    /// Gets or sets JSON serialization options used by the default deserializer.
    /// </summary>
    public JsonSerializerOptions? JsonSerializerOptions { get; set; }

    /// <summary>
    /// Allows customization of queue declaration prior to consuming.
    /// </summary>
    public Action<IModel>? ConfigureChannel { get; set; }

    /// <summary>
    /// Sets a delegate responsible for converting the message body into <typeparamref name="TMessage"/>.
    /// </summary>
    public void SetMessageFactory(Func<ReadOnlyMemory<byte>, TMessage> factory)
    {
        _messageFactory = factory ?? throw new ArgumentNullException(nameof(factory));
    }

    internal TMessage Deserialize(ReadOnlyMemory<byte> body)
    {
        if (_messageFactory is { } factory)
        {
            return factory(body);
        }

        return JsonSerializer.Deserialize<TMessage>(body.Span, JsonSerializerOptions)
            ?? throw new InvalidOperationException("RabbitMQ message payload could not be deserialized.");
    }

    internal ConnectionFactory BuildConnectionFactory()
    {
        if (string.IsNullOrWhiteSpace(QueueName))
        {
            throw new InvalidOperationException("RabbitMQ QueueName must be configured.");
        }

        var factory = new ConnectionFactory
        {
            HostName = HostName,
            Port = Port,
            VirtualHost = VirtualHost,
        };

        if (!string.IsNullOrEmpty(UserName))
        {
            factory.UserName = UserName;
        }

        if (!string.IsNullOrEmpty(Password))
        {
            factory.Password = Password;
        }

        ConfigureConnectionFactory?.Invoke(factory);
        return factory;
    }
}
