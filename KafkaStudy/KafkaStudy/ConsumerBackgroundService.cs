using System.Text.Json;
using Confluent.Kafka;
using KafkaStudy.Infrastructure;
using Microsoft.EntityFrameworkCore;

namespace KafkaStudy;

public class ConsumerBackgroundService : BackgroundService
{
    private readonly ILogger<ConsumerBackgroundService> _logger;
    private readonly IServiceScopeFactory _serviceScopeFactory;

    private readonly ConsumerConfig _config = new()
    {
        BootstrapServers = "localhost:9092",
        GroupId = "order-consumer-group",
        AutoOffsetReset = AutoOffsetReset.Earliest,
        EnableAutoCommit = true
    };

    private readonly IConsumer<string, string> _consumer;

    public ConsumerBackgroundService(
        ILogger<ConsumerBackgroundService> logger,
        IServiceScopeFactory serviceScopeFactory)
    {
        _logger = logger;
        _serviceScopeFactory = serviceScopeFactory;
        _consumer = new ConsumerBuilder<string, string>(_config).Build();
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("ConsumerBackgroundService is starting.");

        return Task.Run(() => Process(stoppingToken), stoppingToken);
    }

    private async Task Process(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                _consumer.Subscribe(topic: "order");

                var result = _consumer.Consume(stoppingToken);

                if (result is null)
                {
                    continue;
                }

                var @event = JsonSerializer.Deserialize<Contracts.Order>(result.Message.Value);

                if (@event is null)
                {
                    _logger.LogError("Failed to deserialize message: {Message}", result.Message.Value);
                    continue;
                }

                using var scope = _serviceScopeFactory.CreateScope();
                
                var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

                var currentVersion = await db.Orders
                    .AsNoTracking()
                    .Where(o => o.Id == @event.Id)
                    .Select(o => o.Version)
                    .SingleOrDefaultAsync(stoppingToken);
                
                if (@event.Version <= currentVersion)
                {
                    _logger.LogInformation("Skipping message: {Message}", result.Message.Value);
                    continue;
                }

                await Task.Delay(1000, stoppingToken);
                
                _logger.LogInformation(
                    "Consumed message: Key = {Key}, Value = {Value}, Offset = {Offset}",
                    result.Message.Key,
                    result.Message.Value,
                    result.Offset);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (ConsumeException ex)
            {
                // Consumer errors should generally be ignored (or logged) unless fatal.
                _logger.LogError(ex, "Consume error");

                if (ex.Error.IsFatal)
                {
                    // https://github.com/edenhill/librdkafka/blob/master/INTRODUCTION.md#fatal-consumer-errors
                    break;
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Unexpected error");
                break;
            }
        }
    }

    public override void Dispose()
    {
        // Commit offsets and leave the group cleanly.
        _consumer.Close();
        _consumer.Dispose();

        base.Dispose();
    }
}