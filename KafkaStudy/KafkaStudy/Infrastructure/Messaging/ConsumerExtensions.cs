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
            services.AddSingleton<IConsumerRunner>(sp =>
            {
                var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
                {
                    // TODO: use IConfiguration
                    BootstrapServers = "localhost:9092",
                    GroupId = groupId,
                    AutoOffsetReset = AutoOffsetReset.Earliest,
                    EnableAutoCommit = true
                }).Build();

                var logger = sp.GetRequiredService<ILogger<ConsumerRunner<TEvent>>>();
                var serviceScopeFactory = sp.GetRequiredService<IServiceScopeFactory>();
            
                return new ConsumerRunner<TEvent>(consumer, logger, serviceScopeFactory, topic);
            });
        }
        
        services.AddScoped<ITypedConsumer<TEvent>, TConsumer>();
    }
}