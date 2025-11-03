using System.Runtime.CompilerServices;
using Amazon.SQS;
using Amazon.SQS.Model;
using FlowWorker.Abstractions;
using Microsoft.Extensions.Logging;

namespace FlowWorker.SQS;

internal sealed class SqsBrokerConsumer<TMessage> : IBrokerConsumer<TMessage>
{
    private readonly SqsConsumerOptions<TMessage> _options;
    private readonly ILogger<SqsBrokerConsumer<TMessage>> _logger;
    private readonly IAmazonSQS _sqs;
    private readonly bool _ownsClient;

    public SqsBrokerConsumer(
        SqsConsumerOptions<TMessage> options,
        IAmazonSQS sqs,
        bool ownsClient,
        ILogger<SqsBrokerConsumer<TMessage>> logger)
    {
        _options = options;
        _sqs = sqs;
        _ownsClient = ownsClient;
        _logger = logger;
    }

    public async IAsyncEnumerable<BrokerMessage<TMessage>> ReadAllAsync([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            ReceiveMessageResponse response;

            try
            {
                response = await _sqs.ReceiveMessageAsync(new ReceiveMessageRequest
                {
                    QueueUrl = _options.QueueUrl,
                    MaxNumberOfMessages = _options.MaxNumberOfMessages,
                    WaitTimeSeconds = (int)Math.Clamp(_options.WaitTime.TotalSeconds, 0, 20),
                    VisibilityTimeout = _options.VisibilityTimeout.HasValue ? (int)_options.VisibilityTimeout.Value.TotalSeconds : (int?)null
                }, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                yield break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to receive messages from SQS queue {QueueUrl}", _options.QueueUrl);
                await Task.Delay(TimeSpan.FromSeconds(5), cancellationToken);
                continue;
            }

            foreach (var message in response.Messages)
            {
                TMessage payload;
                try
                {
                    payload = _options.Deserialize(message);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Failed to deserialize SQS message {MessageId}", message.MessageId);
                    await SafeChangeVisibilityAsync(message, 0, cancellationToken);
                    continue;
                }

                var metadata = new Dictionary<string, object?>
                {
                    ["MessageId"] = message.MessageId,
                    ["ReceiptHandle"] = message.ReceiptHandle
                };

                var ack = new Func<CancellationToken, ValueTask>(async ct =>
                {
                    try
                    {
                        await _sqs.DeleteMessageAsync(_options.QueueUrl, message.ReceiptHandle, ct).ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Failed to delete SQS message {MessageId}", message.MessageId);
                    }
                });

                var reject = new Func<Exception?, CancellationToken, ValueTask>(async (exception, ct) =>
                {
                    if (exception is not null)
                    {
                        _logger.LogError(exception, "SQS message handler threw for message {MessageId}", message.MessageId);
                    }

                    await SafeChangeVisibilityAsync(message, 0, ct).ConfigureAwait(false);
                });

                yield return new BrokerMessage<TMessage>(payload, ack, reject, metadata);
                await Task.Yield();
            }
        }
    }

    private async Task SafeChangeVisibilityAsync(Message message, int timeoutSeconds, CancellationToken cancellationToken)
    {
        try
        {
            await _sqs.ChangeMessageVisibilityAsync(new ChangeMessageVisibilityRequest
            {
                QueueUrl = _options.QueueUrl,
                ReceiptHandle = message.ReceiptHandle,
                VisibilityTimeout = timeoutSeconds
            }, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to change visibility for SQS message {MessageId}", message.MessageId);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_ownsClient)
        {
            _sqs.Dispose();
        }

        await Task.CompletedTask;
    }
}
