using JetBrains.Annotations;

namespace KafkaStudy.Contracts;

[PublicAPI]
public record Order(Guid Id, Guid EventId, int Version);