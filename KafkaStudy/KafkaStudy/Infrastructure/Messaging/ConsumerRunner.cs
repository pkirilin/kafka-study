using Confluent.Kafka;
using KafkaStudy.Inbox;
using Microsoft.EntityFrameworkCore;

namespace KafkaStudy.Infrastructure.Messaging;

public class ConsumerRunner<TEvent>(
    IConsumer<string, string> consumer,
    ILogger<ConsumerRunner<TEvent>> logger,
    IServiceScopeFactory serviceScopeFactory,
    string topic) : IConsumerRunner
{
    public Task Run(CancellationToken stoppingToken)
    {
        return Task.Run(() => ConsumeLoop(stoppingToken), stoppingToken);
    }

    private async Task ConsumeLoop(CancellationToken stoppingToken)
    {
        logger.LogInformation("Starting consumer runner for event {EventType}", typeof(TEvent).FullName);
        
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                consumer.Subscribe(topic);

                var result = consumer.Consume(stoppingToken);

                if (result is null)
                {
                    continue;
                }
                
                using var scope = serviceScopeFactory.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
                var messageExists = await db.InboxMessages.AnyAsync(m => m.Key == result.Message.Key, stoppingToken);
                
                if (messageExists)
                {
                    logger.LogInformation("Message {MessageKey} already processed, skipping", result.Message.Key);
                    continue;
                }
                
                var timeProvider = scope.ServiceProvider.GetRequiredService<TimeProvider>();
                
                var inboxMessage = new InboxMessage
                {
                    Id = Guid.CreateVersion7(),
                    Key = result.Message.Key,
                    Data = result.Message.Value,
                    Type = typeof(TEvent).ToString(),
                    Offset = result.Offset,
                    ReceivedAt = timeProvider.GetUtcNow().UtcDateTime,
                    Processed = false
                };
                
                db.InboxMessages.Add(inboxMessage);
                await db.SaveChangesAsync(stoppingToken);
                logger.LogInformation("Saved message {MessageKey} to inbox", result.Message.Key);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (ConsumeException ex)
            {
                // Consumer errors should generally be ignored (or logged) unless fatal.
                logger.LogError(ex, "Consume error");

                if (ex.Error.IsFatal)
                {
                    // https://github.com/edenhill/librdkafka/blob/master/INTRODUCTION.md#fatal-consumer-errors
                    break;
                }
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Unexpected error");
                break;
            }
        }
    }

    public void Dispose()
    {
        // Commit offsets and leave the group cleanly.
        consumer.Close();
        consumer.Dispose();
    }
}