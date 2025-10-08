using System.Text.Json;
using KafkaStudy.Contracts;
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
        while (!stoppingToken.IsCancellationRequested)
        {
            using var scope = scopeFactory.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

            var messages = await db.InboxMessages
                .Where(m => !m.Processed)
                .OrderBy(m => m.ReceivedAt)
                .Take(BatchSize)
                .ToListAsync(stoppingToken);

            foreach (var msg in messages)
            {
                try
                {
                    var eventType = Type.GetType(msg.Type);

                    if (eventType is null)
                    {
                        logger.LogWarning("Failed to get type {Type} for inbox message {MessageId}, skipping", msg.Type, msg.Id);
                        continue;
                    }

                    var @event = JsonSerializer.Deserialize(msg.Data, eventType);

                    if (@event is null)
                    {
                        logger.LogWarning("Failed to deserialize inbox message {MessageId}, skipping", msg.Id);
                        continue;
                    }

                    // TODO: avoid harcoding event types
                    if (@event is Order orderEvent)
                    {
                        var consumer = scope.ServiceProvider.GetRequiredService<ITypedConsumer<Order>>();
                        
                        await consumer.Consume(new TypedMessage<Order>(
                            Key: msg.Key,
                            Value: orderEvent,
                            RawValue: msg.Data,
                            Offset: msg.Offset
                        ), stoppingToken);
                    }
                    
                    // TODO: handle and log unknown event types

                    msg.Processed = true;
                }
                catch (Exception)
                {
                    // Log and skip to remain unprocessed
                }
            }

            await db.SaveChangesAsync(stoppingToken);
            await Task.Delay(1000, stoppingToken);
        }
    }
}