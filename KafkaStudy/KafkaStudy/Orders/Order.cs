namespace KafkaStudy.Orders;

public class Order
{
    public required Guid Id { get; init; }
    public required int Version { get; set; }
    public required OrderStatus Status { get; set; }
}