using JetBrains.Annotations;
using KafkaStudy.Orders;

namespace KafkaStudy.Contracts;

[PublicAPI]
public record Order(Guid Id, Guid EventId, int Version, OrderStatus Status);