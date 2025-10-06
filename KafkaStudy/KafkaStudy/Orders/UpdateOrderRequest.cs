namespace KafkaStudy.Orders;

public record UpdateOrderRequest(Guid Id, OrderStatus Status);