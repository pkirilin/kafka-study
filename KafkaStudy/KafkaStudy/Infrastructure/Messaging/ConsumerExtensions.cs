using Confluent.Kafka;

namespace KafkaStudy.Infrastructure.Messaging;

public static class ConsumerExtensions
{
    public static void AddTypedConsumer<TEvent, TConsumer>(
        this IServiceCollection services,
        string groupId,
        string topic,
        int partitions) where TConsumer : class, ITypedConsumer<TEvent>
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
        
        services.AddScoped<ITypedConsumer<TEvent>, TConsumer>();
    }
}