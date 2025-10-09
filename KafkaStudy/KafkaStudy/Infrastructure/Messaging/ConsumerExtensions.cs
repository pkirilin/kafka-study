using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace KafkaStudy.Infrastructure.Messaging;

public static class ConsumerExtensions
{
    public static void AddTypedConsumer<TEvent, TConsumer>(
        this IServiceCollection services,
        string groupId,
        string topic,
        int partitions) where TConsumer : ConsumerBase<TEvent>
    {
        for (var i = 0; i < partitions; i++)
        {
            services.AddSingleton<IConsumerRunner>(provider =>
            {
                var configuration = provider.GetRequiredService<IConfiguration>();
                
                var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
                {
                    BootstrapServers = configuration["Kafka:BootstrapServers"],
                    GroupId = groupId,
                    AutoOffsetReset = AutoOffsetReset.Earliest,
                    EnableAutoCommit = true
                }).Build();

                var logger = provider.GetRequiredService<ILogger<ConsumerRunner<TEvent>>>();
                var serviceScopeFactory = provider.GetRequiredService<IServiceScopeFactory>();
            
                return new ConsumerRunner<TEvent>(consumer, logger, serviceScopeFactory, topic);
            });
        }
        
        services.AddScoped<ConsumerBase<TEvent>, TConsumer>();
        services.AddScoped<IMessageConsumer, TConsumer>();
        services.TryAddScoped<ConsumerRegistry>();
    }
}