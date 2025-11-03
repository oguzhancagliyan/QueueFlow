using System.Runtime.CompilerServices;
using Confluent.Kafka;
using FlowWorker.Abstractions;
using Microsoft.Extensions.Logging;

namespace FlowWorker.Kafka;

internal sealed class KafkaBrokerConsumer<TMessage> : IBrokerConsumer<TMessage>
{
    private readonly FlowWorkerOptions<TMessage> _workerOptions;
    private readonly KafkaConsumerOptions<TMessage> _options;
    private readonly ILogger<KafkaBrokerConsumer<TMessage>> _logger;
    private readonly IConsumer<byte[], byte[]> _consumer;

    public KafkaBrokerConsumer(
        FlowWorkerOptions<TMessage> workerOptions,
        KafkaConsumerOptions<TMessage> options,
        ILogger<KafkaBrokerConsumer<TMessage>> logger)
    {
        _workerOptions = workerOptions;
        _options = options;
        _logger = logger;

        var config = new ConsumerConfig
        {
            BootstrapServers = options.BootstrapServers,
            GroupId = options.GroupId,
            AutoOffsetReset = options.AutoOffsetReset,
            EnableAutoCommit = workerOptions.CommitMode == CommitMode.Auto,
            ClientId = options.ClientId ?? $"flowworker-{Guid.NewGuid():N}",
        };

        options.ConfigureConsumerConfig?.Invoke(config);

        _consumer = new ConsumerBuilder<byte[], byte[]>(config).Build();
        _consumer.Subscribe(options.Topic);
    }

    public async IAsyncEnumerable<BrokerMessage<TMessage>> ReadAllAsync([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            ConsumeResult<byte[], byte[]>? result = null;

            try
            {
                result = _consumer.Consume(cancellationToken);
            }
            catch (ConsumeException consumeException)
            {
                _logger.LogError(consumeException, "Kafka consume error on topic {Topic}", _options.Topic);
                continue;
            }
            catch (OperationCanceledException)
            {
                yield break;
            }

            if (result is null || result.Message is null)
            {
                continue;
            }

            TMessage payload;

            try
            {
                payload = _options.Deserialize(result);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to deserialize Kafka message from topic {Topic} at offset {Offset}", result.Topic, result.Offset);
                continue;
            }

            var metadata = new Dictionary<string, object?>
            {
                ["Topic"] = result.Topic,
                ["Partition"] = result.Partition.Value,
                ["Offset"] = result.Offset.Value,
                ["Timestamp"] = result.Message.Timestamp.UtcDateTime
            };

            var ack = new Func<CancellationToken, ValueTask>(_ =>
            {
                if (_workerOptions.CommitMode == CommitMode.Manual)
                {
                    try
                    {
                        _consumer.Commit(result);
                    }
                    catch (Exception commitException)
                    {
                        _logger.LogError(commitException, "Failed to commit Kafka offset {Offset}", result.Offset);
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
                        _consumer.Seek(result.TopicPartitionOffset);
                    }
                    catch (Exception seekException)
                    {
                        _logger.LogError(seekException, "Failed to seek Kafka partition {Partition} offset {Offset}", result.Partition, result.Offset);
                    }
                }
                else
                {
                    if (exception is not null)
                    {
                        _logger.LogError(exception, "Kafka message processing failed for topic {Topic}", result.Topic);
                    }
                }

                return ValueTask.CompletedTask;
            });

            yield return new BrokerMessage<TMessage>(payload, ack, reject, metadata);
            await Task.Yield();
        }
    }

    public ValueTask DisposeAsync()
    {
        _consumer.Close();
        _consumer.Dispose();
        return ValueTask.CompletedTask;
    }
}
