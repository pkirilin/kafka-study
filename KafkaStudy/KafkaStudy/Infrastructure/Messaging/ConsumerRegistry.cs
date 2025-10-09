using System.Collections.Concurrent;

namespace KafkaStudy.Infrastructure.Messaging;

public class ConsumerRegistry(IEnumerable<IMessageConsumer> consumers)
{
    private readonly ConcurrentDictionary<Type, IMessageConsumer> _consumers =
        new(consumers.ToDictionary(c => c.EventType));

    public IMessageConsumer? GetConsumer(Type eventType)
    {
        _consumers.TryGetValue(eventType, out var consumer);
        return consumer;
    }
}