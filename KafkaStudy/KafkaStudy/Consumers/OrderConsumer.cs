using JetBrains.Annotations;
using KafkaStudy.Infrastructure;
using KafkaStudy.Infrastructure.Messaging;
using KafkaStudy.Orders;

namespace KafkaStudy.Consumers;

[UsedImplicitly]
public class OrderConsumer(AppDbContext db, ILogger<OrderConsumer> logger) : ConsumerBase<Contracts.Order>
{
    protected override async Task<bool> Consume(TypedMessage<Contracts.Order> message, CancellationToken cancellationToken)
    {
        var order = await db.Orders.FindAsync([message.Value.Id], cancellationToken);
                
        if (order is null)
        {
            db.Orders.Add(new Order
            {
                Id = message.Value.Id,
                Version = message.Value.Version,
                Status = message.Value.Status
            });
        
            await db.SaveChangesAsync(cancellationToken);
            logger.LogInformation("Consumed and created order {OrderId}", message.Value.Id);
            return true;
        }

        if (message.Value.Version <= order.Version)
        {
            logger.LogInformation("Skipping message: {Message}", message.RawValue);
            return false;
        }
        
        order.Status = message.Value.Status;
        order.Version = message.Value.Version;
        await db.SaveChangesAsync(cancellationToken);
        logger.LogInformation("Consumed and updated order {OrderId}", message.Value.Id);
        
        logger.LogInformation(
            "Consumed message: Key = {Key}, Value = {Value}, Offset = {Offset}",
            message.Key,
            message.RawValue,
            message.Offset);
        
        return true;
    }
}