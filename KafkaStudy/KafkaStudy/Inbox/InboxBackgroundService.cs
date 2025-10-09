using System.Text.Json;
using KafkaStudy.Infrastructure;
using KafkaStudy.Infrastructure.Messaging;
using Microsoft.EntityFrameworkCore;

namespace KafkaStudy.Inbox;

public class InboxBackgroundService(
    IServiceScopeFactory scopeFactory,
    ILogger<InboxBackgroundService> logger) : BackgroundService
{
    private const int BatchSize = 100;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("Inbox background service started");
        
        while (!stoppingToken.IsCancellationRequested)
        {
            using var scope = scopeFactory.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
            var consumerRegistry = scope.ServiceProvider.GetRequiredService<ConsumerRegistry>();

            var messages = await db.InboxMessages
                .Where(m => !m.Processed)
                .OrderBy(m => m.ReceivedAt)
                .Take(BatchSize)
                .ToListAsync(stoppingToken);

            if (messages.Count == 0)
            {
                await Task.Delay(1000, stoppingToken);
                continue;
            }
            
            logger.LogInformation("Found {Count} unprocessed inbox messages", messages.Count);
            
            foreach (var message in messages)
            {
                try
                {
                    var eventType = Type.GetType(message.Type);

                    if (eventType is null)
                    {
                        logger.LogWarning("Failed to get type {Type} for inbox message {MessageId}, skipping", message.Type, message.Id);
                        continue;
                    }

                    var @event = JsonSerializer.Deserialize(message.Data, eventType);

                    if (@event is null)
                    {
                        logger.LogWarning("Failed to deserialize inbox message {MessageId}, skipping", message.Id);
                        continue;
                    }

                    var consumer = consumerRegistry.GetConsumer(eventType);

                    if (consumer is null)
                    {
                        logger.LogWarning("No consumer found for event type {EventType}, skipping message {MessageId}", eventType.Name, message.Id);
                        continue;
                    }

                    var messageType = typeof(TypedMessage<>).MakeGenericType(eventType);
                    var typedMessage = Activator.CreateInstance(messageType, message.Key, @event, message.Data, message.Offset);

                    if (typedMessage is null)
                    {
                        logger.LogError("Failed to create TypedMessage for event type {EventType}, skipping message {MessageId}", eventType.Name, message.Id);
                        continue;
                    }

                    await consumer.Consume(typedMessage, stoppingToken);
                    logger.LogInformation("Consumed inbox message {MessageId}", message.Id);
                    message.Processed = true;
                }
                catch (Exception e)
                {
                    logger.LogError(e, "Error processing inbox message {MessageId}", message.Id);
                }
            }

            await db.SaveChangesAsync(stoppingToken);
            logger.LogInformation("Processed {Count} inbox messages", messages.Count);
            await Task.Delay(1000, stoppingToken);
        }
    }
}