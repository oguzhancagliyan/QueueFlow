using System.Threading.Channels;
using FlowWorker.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace FlowWorker.Hosting;

internal sealed class FlowWorkerHostedService<TMessage> : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IEnumerable<IBrokerConsumerFactory> _factories;
    private readonly IOptions<FlowWorkerOptions<TMessage>> _options;
    private readonly ILogger<FlowWorkerHostedService<TMessage>> _logger;
    private readonly IServiceProvider _serviceProvider;

    public FlowWorkerHostedService(
        IServiceScopeFactory scopeFactory,
        IEnumerable<IBrokerConsumerFactory> factories,
        IOptions<FlowWorkerOptions<TMessage>> options,
        ILogger<FlowWorkerHostedService<TMessage>> logger,
        IServiceProvider serviceProvider)
    {
        _scopeFactory = scopeFactory;
        _factories = factories;
        _options = options;
        _logger = logger;
        _serviceProvider = serviceProvider;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var options = _options.Value;
        ValidateOptions(options);

        var factory = _factories.FirstOrDefault(f => f.BrokerType == options.Broker)
            ?? throw new InvalidOperationException($"No broker consumer factory registered for broker '{options.Broker}'.");

        await using var consumer = factory.CreateConsumer(options, _serviceProvider);
        var channel = Channel.CreateBounded<BrokerMessage<TMessage>>(new BoundedChannelOptions(options.PrefetchCount)
        {
            FullMode = BoundedChannelFullMode.Wait
        });

        _logger.LogInformation("Starting FlowWorker for {MessageType} using {Broker} with {WorkerCount} workers", typeof(TMessage).Name, options.Broker, options.WorkerCount);

        var producerTask = ProduceAsync(channel.Writer, consumer, stoppingToken);
        var workers = Enumerable.Range(0, options.WorkerCount)
            .Select(index => Task.Run(() => ConsumeAsync(channel.Reader, options, index + 1, stoppingToken), stoppingToken))
            .ToArray();

        try
        {
            await Task.WhenAll(workers.Prepend(producerTask));
        }
        catch (OperationCanceledException)
        {
            // graceful shutdown
        }

        _logger.LogInformation("FlowWorker for {MessageType} stopped", typeof(TMessage).Name);
    }

    private static void ValidateOptions(FlowWorkerOptions<TMessage> options)
    {
        if (options.WorkerCount <= 0)
        {
            throw new InvalidOperationException("WorkerCount must be greater than zero.");
        }

        if (options.PrefetchCount <= 0)
        {
            throw new InvalidOperationException("PrefetchCount must be greater than zero.");
        }
    }

    private async Task ProduceAsync(ChannelWriter<BrokerMessage<TMessage>> writer, IBrokerConsumer<TMessage> consumer, CancellationToken cancellationToken)
    {
        try
        {
            await foreach (var message in consumer.ReadAllAsync(cancellationToken))
            {
                await writer.WriteAsync(message, cancellationToken);
            }
        }
        catch (OperationCanceledException)
        {
            // expected during shutdown
        }
        catch (Exception exception)
        {
            _logger.LogError(exception, "Unhandled exception while reading from broker {Broker}", _options.Value.Broker);

            if (_options.Value.ErrorHandler is { } errorHandler)
            {
                try
                {
                    await errorHandler.Invoke(exception, cancellationToken);
                }
                catch (Exception errorHandlerEx)
                {
                    _logger.LogError(errorHandlerEx, "Error handler threw while handling broker exception for {MessageType}", typeof(TMessage).Name);
                }
            }
        }
        finally
        {
            writer.TryComplete();
        }
    }

    private async Task ConsumeAsync(ChannelReader<BrokerMessage<TMessage>> reader, FlowWorkerOptions<TMessage> options, int workerId, CancellationToken cancellationToken)
    {
        await foreach (var message in reader.ReadAllAsync(cancellationToken))
        {
            using var scope = _scopeFactory.CreateScope();

            try
            {
                var handler = scope.ServiceProvider.GetRequiredService<IMessageHandler<TMessage>>();
                await handler.HandleAsync(message.Payload, cancellationToken);
                await message.AcknowledgeAsync(cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                _logger.LogDebug("Worker {WorkerId} cancelled", workerId);
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Worker {WorkerId} failed to process message of type {MessageType}", workerId, typeof(TMessage).Name);

                if (options.ErrorHandler is not null)
                {
                    try
                    {
                        await options.ErrorHandler.Invoke(ex, cancellationToken);
                    }
                    catch (Exception errorHandlerEx)
                    {
                        _logger.LogError(errorHandlerEx, "Error handler threw an exception for {MessageType}", typeof(TMessage).Name);
                    }
                }

                try
                {
                    await message.RejectAsync(ex, cancellationToken);
                }
                catch (Exception rejectEx)
                {
                    _logger.LogError(rejectEx, "Failed to reject message of type {MessageType}", typeof(TMessage).Name);
                }
            }
        }
    }
}
