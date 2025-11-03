using FlowWorker.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace FlowWorker.Kafka;

/// <summary>
/// Dependency injection helpers for enabling Kafka support.
/// </summary>
public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers the Kafka consumer factory.
    /// </summary>
    public static IServiceCollection AddKafkaFlowWorker(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IBrokerConsumerFactory, KafkaConsumerFactory>());
        return services;
    }
}
