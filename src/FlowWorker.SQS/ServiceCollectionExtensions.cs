using FlowWorker.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace FlowWorker.SQS;

/// <summary>
/// Dependency injection helpers for enabling SQS support.
/// </summary>
public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers the SQS consumer factory.
    /// </summary>
    public static IServiceCollection AddSqsFlowWorker(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IBrokerConsumerFactory, SqsConsumerFactory>());
        return services;
    }
}
