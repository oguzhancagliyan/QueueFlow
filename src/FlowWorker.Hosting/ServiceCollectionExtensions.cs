using FlowWorker.Abstractions;
using Microsoft.Extensions.DependencyInjection;

namespace FlowWorker.Hosting;

/// <summary>
/// Dependency injection extensions for registering FlowWorker pipelines.
/// </summary>
public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers a FlowWorker pipeline and a strongly typed message handler.
    /// </summary>
    public static IServiceCollection AddFlowWorker<TMessage, THandler>(
        this IServiceCollection services,
        Action<FlowWorkerOptions<TMessage>> configure)
        where THandler : class, IMessageHandler<TMessage>
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        services.AddFlowWorker(configure);
        services.AddMessageHandler<THandler>();
        return services;
    }

    /// <summary>
    /// Registers the FlowWorker pipeline for the specified message type.
    /// </summary>
    public static IServiceCollection AddFlowWorker<TMessage>(
        this IServiceCollection services,
        Action<FlowWorkerOptions<TMessage>> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        services.AddOptions<FlowWorkerOptions<TMessage>>().Configure(configure);
        services.AddHostedService<FlowWorkerHostedService<TMessage>>();
        return services;
    }

    /// <summary>
    /// Registers a message handler by inferring its <see cref="IMessageHandler{T}"/> implementation.
    /// </summary>
    public static IServiceCollection AddMessageHandler<THandler>(this IServiceCollection services)
        where THandler : class
    {
        ArgumentNullException.ThrowIfNull(services);

        var handlerType = typeof(THandler);
        var handlerInterfaces = handlerType.GetInterfaces()
            .Where(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IMessageHandler<>))
            .ToArray();

        if (handlerInterfaces.Length == 0)
        {
            throw new InvalidOperationException($"Type '{handlerType.FullName}' does not implement IMessageHandler<T>.");
        }

        foreach (var handlerInterface in handlerInterfaces)
        {
            services.AddScoped(handlerInterface, handlerType);
        }

        return services;
    }
}
