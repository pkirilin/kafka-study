namespace KafkaStudy.Infrastructure.Messaging;

public abstract class ConsumerBase<T> : IMessageConsumer
{
    protected abstract Task<bool> Consume(TypedMessage<T> message, CancellationToken cancellationToken);
    
    public Type EventType => typeof(T);
    
    public Task<bool> Consume(object message, CancellationToken cancellationToken)
    {
        if (message is TypedMessage<T> typedMessage)
        {
            return Consume(typedMessage, cancellationToken);
        }

        return Task.FromResult(false);
    }
}