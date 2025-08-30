using System.Text.Json;
using Confluent.Kafka;
using KafkaStudy.Infrastructure;
using Microsoft.EntityFrameworkCore;

namespace KafkaStudy.Outbox;

public class OutboxBackgroundService(
    IProducer<string, string> producer,
    ILogger<OutboxBackgroundService> logger,
    IServiceScopeFactory serviceScopeFactory,
    TimeProvider timeProvider) : BackgroundService
{
    private const int BatchSize = 100;
    
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                using var scope = serviceScopeFactory.CreateScope();
                
                var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
                
                var messages = await db.OutboxMessages
                    .Where(m => m.ProcessedAt == null)
                    .OrderBy(m => m.CreatedAt)
                    .Take(BatchSize)
                    .ToListAsync(stoppingToken);

                await Parallel.ForEachAsync(messages, stoppingToken, ProcessOutboxMessage);
            }
            catch (Exception e)
            {
                logger.LogError(e, "Failed to process outbox messages");
            }
            
            await Task.Delay(5000, stoppingToken);
        }
    }

    private async ValueTask ProcessOutboxMessage(OutboxMessage message, CancellationToken cancellationToken)
    {
        var eventType = Type.GetType(message.Type);
                    
        if (eventType is null)
        {
            logger.LogWarning("Failed to get type {Type} for outbox message {MessageId}", message.Type, message.Id);
            message.Error = "Failed to get type";
            return;
        }
                    
        var @event = JsonSerializer.Deserialize(message.Data, eventType);
                    
        if (@event is null)
        {
            logger.LogWarning("Failed to deserialize outbox message {MessageId}", message.Id);
            message.Error = "Failed to deserialize";
            return;
        }
                    
        await producer.ProduceAsync(
            topic: message.Topic,
            message: new Message<string, string>
            {
                Key = message.EventId.ToString("N"),
                Value = JsonSerializer.Serialize(@event)
            },
            cancellationToken);

        using var scope = serviceScopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

        db.OutboxMessages.Update(message);
        message.ProcessedAt = timeProvider.GetUtcNow().UtcDateTime;
        message.Error = null;

        await db.SaveChangesAsync(cancellationToken);
    }
}