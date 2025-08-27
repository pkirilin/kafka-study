using System.Text.Json;
using Confluent.Kafka;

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

                var @event = JsonSerializer.Deserialize<TEvent>(result.Message.Value);

                if (@event is null)
                {
                    logger.LogError("Failed to deserialize message: {Message}", result.Message.Value);
                    continue;
                }

                using var scope = serviceScopeFactory.CreateScope();
                
                var typedConsumer = scope.ServiceProvider.GetRequiredService<ITypedConsumer<TEvent>>();

                var message = new TypedMessage<TEvent>(
                    Key: result.Message.Key,
                    Value: @event,
                    RawValue: result.Message.Value,
                    Offset: result.Offset
                );

                await typedConsumer.Consume(message, stoppingToken);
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