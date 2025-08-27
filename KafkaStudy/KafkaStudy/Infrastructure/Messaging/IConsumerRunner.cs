namespace KafkaStudy.Infrastructure.Messaging;

public interface IConsumerRunner : IDisposable
{
    Task Run(CancellationToken stoppingToken);
}