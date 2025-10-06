using JetBrains.Annotations;

namespace KafkaStudy.Orders;

[PublicAPI]
public enum OrderStatus
{
    Created = 0,
    Accepted = 1,
    Shipped = 2,
    Canceled = 3
}