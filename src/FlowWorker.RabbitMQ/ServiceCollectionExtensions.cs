using FlowWorker.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace FlowWorker.RabbitMQ;

/// <summary>
/// Dependency injection helpers for enabling RabbitMQ support.
/// </summary>
public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers the RabbitMQ consumer factory.
    /// </summary>
    public static IServiceCollection AddRabbitMqFlowWorker(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IBrokerConsumerFactory, RabbitMqConsumerFactory>());
        return services;
    }
}
