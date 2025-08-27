namespace KafkaStudy.Infrastructure.Messaging;

public interface ITypedConsumer<T>
{
    Task<bool> Consume(TypedMessage<T> message, CancellationToken cancellationToken);
}