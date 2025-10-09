namespace KafkaStudy.Infrastructure.Messaging;

public interface IMessageConsumer
{
    Type EventType { get; }

    Task<bool> Consume(object message, CancellationToken cancellationToken);
}
