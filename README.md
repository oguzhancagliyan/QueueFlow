# QueueFlow

QueueFlow is a broker-agnostic worker/consumer framework for .NET inspired by Go's goroutines and channels. It provides a simple way to wire message handlers to Kafka, RabbitMQ, or AWS SQS without having to manage threading, acknowledgements, or broker-specific SDKs in your application code.

## Packages

| Package | Description |
| --- | --- |
| `FlowWorker.Abstractions` | Core contracts shared by all packages. |
| `FlowWorker.Hosting` | Hosted service orchestration and dependency injection helpers. |
| `FlowWorker.Kafka` | Kafka consumer implementation. |
| `FlowWorker.RabbitMQ` | RabbitMQ consumer implementation. |
| `FlowWorker.SQS` | AWS SQS consumer implementation. |

## Getting Started

1. Install the required packages from NuGet (or via local project references while developing).
2. Register the broker factory and configure your worker in `Program.cs`:

```csharp
using FlowWorker.Hosting;
using FlowWorker.Kafka; // or RabbitMQ/SQS

builder.Services.AddKafkaFlowWorker();

builder.Services.AddFlowWorker<PaymentMessage, PaymentHandler>(options =>
{
    options.WorkerCount = 5;
    options.CommitMode = CommitMode.Manual;

    options.ConfigureKafka(kafka =>
    {
        kafka.BootstrapServers = "localhost:9092";
        kafka.Topic = "payments";
        kafka.GroupId = "payment-workers";
    });
});
```

3. Implement your business logic by providing an `IMessageHandler<T>`:

```csharp
public sealed class PaymentHandler : IMessageHandler<PaymentMessage>
{
    public Task HandleAsync(PaymentMessage message, CancellationToken cancellationToken)
    {
        Console.WriteLine($"Processing payment {message.Id}");
        return Task.CompletedTask;
    }
}
```

The framework will bootstrap the configured number of workers, stream messages from the selected broker through a channel, invoke your handler concurrently, and acknowledge or re-queue messages according to the configured commit mode.

## Features

- Worker pool implemented on top of `System.Threading.Channels` for backpressure aware pipelines.
- Broker-specific acknowledgement semantics abstracted behind a common `BrokerMessage<T>` contract.
- Dependency injection helpers that automatically register hosted services and handlers.
- Extensible design that allows additional brokers to plug in by implementing `IBrokerConsumerFactory`.
- Optional error callbacks to integrate with logging, metrics, or retry policies.

## Building

A full .NET SDK is required to build the solution locally. Once installed, run:

```bash
dotnet restore
dotnet build QueueFlow.sln
```

## Contributing

Contributions are welcome! Please open an issue or pull request describing the change you would like to make.
