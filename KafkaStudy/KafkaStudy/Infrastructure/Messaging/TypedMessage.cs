namespace KafkaStudy.Infrastructure.Messaging;

public record TypedMessage<TEvent>(string Key, TEvent Value, string RawValue, long Offset);