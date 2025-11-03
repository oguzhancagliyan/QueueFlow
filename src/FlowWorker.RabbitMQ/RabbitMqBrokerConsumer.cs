using System.Runtime.CompilerServices;
using System.Threading.Channels;
using FlowWorker.Abstractions;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace FlowWorker.RabbitMQ;

internal sealed class RabbitMqBrokerConsumer<TMessage> : IBrokerConsumer<TMessage>
{
    private readonly FlowWorkerOptions<TMessage> _workerOptions;
    private readonly RabbitMqConsumerOptions<TMessage> _options;
    private readonly ILogger<RabbitMqBrokerConsumer<TMessage>> _logger;
    private readonly IConnection _connection;
    private readonly IModel _channel;
    private readonly AsyncEventingBasicConsumer _consumer;
    private readonly Channel<BrokerMessage<TMessage>> _messageChannel;
    private readonly string _consumerTag;

    public RabbitMqBrokerConsumer(
        FlowWorkerOptions<TMessage> workerOptions,
        RabbitMqConsumerOptions<TMessage> options,
        ILogger<RabbitMqBrokerConsumer<TMessage>> logger)
    {
        _workerOptions = workerOptions;
        _options = options;
        _logger = logger;
        _messageChannel = Channel.CreateUnbounded<BrokerMessage<TMessage>>(new UnboundedChannelOptions
        {
            SingleWriter = false,
            SingleReader = false
        });

        var factory = options.BuildConnectionFactory();
        _connection = factory.CreateConnection();
        _channel = _connection.CreateModel();

        options.ConfigureChannel?.Invoke(_channel);

        if (!string.IsNullOrEmpty(options.Exchange))
        {
            _channel.QueueBind(options.QueueName, options.Exchange, options.RoutingKey);
        }

        ushort prefetch = (ushort)Math.Clamp(_workerOptions.PrefetchCount, 1, ushort.MaxValue);
        _channel.BasicQos(0, prefetch, false);

        _consumer = new AsyncEventingBasicConsumer(_channel);
        _consumer.Received += OnMessageReceivedAsync;

        _consumerTag = _channel.BasicConsume(
            queue: options.QueueName,
            autoAck: _workerOptions.CommitMode == CommitMode.Auto,
            consumer: _consumer);
    }

    public async IAsyncEnumerable<BrokerMessage<TMessage>> ReadAllAsync([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        using var registration = cancellationToken.Register(() => _messageChannel.Writer.TryComplete());
        await foreach (var message in _messageChannel.Reader.ReadAllAsync(cancellationToken))
        {
            yield return message;
        }
    }

    private Task OnMessageReceivedAsync(object sender, BasicDeliverEventArgs args)
    {
        try
        {
            var payload = _options.Deserialize(args.Body);

            var metadata = new Dictionary<string, object?>
            {
                ["Exchange"] = args.Exchange,
                ["RoutingKey"] = args.RoutingKey,
                ["DeliveryTag"] = args.DeliveryTag
            };

            var ack = new Func<CancellationToken, ValueTask>(_ =>
            {
                if (_workerOptions.CommitMode == CommitMode.Manual)
                {
                    try
                    {
                        _channel.BasicAck(args.DeliveryTag, multiple: false);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Failed to acknowledge RabbitMQ message {DeliveryTag}", args.DeliveryTag);
                    }
                }

                return ValueTask.CompletedTask;
            });

            var reject = new Func<Exception?, CancellationToken, ValueTask>((exception, _) =>
            {
                if (_workerOptions.CommitMode == CommitMode.Manual)
                {
                    try
                    {
                        _channel.BasicNack(args.DeliveryTag, multiple: false, requeue: true);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Failed to reject RabbitMQ message {DeliveryTag}", args.DeliveryTag);
                    }
                }
                else if (exception is not null)
                {
                    _logger.LogError(exception, "RabbitMQ message handler threw for delivery {DeliveryTag}", args.DeliveryTag);
                }

                return ValueTask.CompletedTask;
            });

            var brokerMessage = new BrokerMessage<TMessage>(payload, ack, reject, metadata);

            try
            {
                if (!_messageChannel.Writer.TryWrite(brokerMessage))
                {
                    return _messageChannel.Writer.WriteAsync(brokerMessage).AsTask();
                }
            }
            catch (ChannelClosedException)
            {
                if (_workerOptions.CommitMode == CommitMode.Manual)
                {
                    _channel.BasicNack(args.DeliveryTag, multiple: false, requeue: true);
                }
            }

            return Task.CompletedTask;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to process RabbitMQ delivery {DeliveryTag}", args.DeliveryTag);

            if (_workerOptions.CommitMode == CommitMode.Manual)
            {
                try
                {
                    _channel.BasicNack(args.DeliveryTag, multiple: false, requeue: true);
                }
                catch (Exception nackEx)
                {
                    _logger.LogError(nackEx, "Failed to requeue RabbitMQ message {DeliveryTag}", args.DeliveryTag);
                }
            }

            return Task.CompletedTask;
        }
    }

    public ValueTask DisposeAsync()
    {
        try
        {
            _channel.BasicCancel(_consumerTag);
        }
        catch
        {
            // ignore cancellation errors
        }

        _consumer.Received -= OnMessageReceivedAsync;
        _channel.Close();
        _channel.Dispose();
        _connection.Close();
        _connection.Dispose();
        _messageChannel.Writer.TryComplete();
        return ValueTask.CompletedTask;
    }
}
