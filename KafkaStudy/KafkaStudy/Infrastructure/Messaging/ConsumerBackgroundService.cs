namespace KafkaStudy.Infrastructure.Messaging;

public class ConsumerBackgroundService(
    ILogger<ConsumerBackgroundService> logger,
    IEnumerable<IConsumerRunner> runners)
    : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("ConsumerBackgroundService is starting.");
        
        var runnerTasks = runners.Select(p => p.Run(stoppingToken));

        return Task.WhenAll(runnerTasks);
    }
}