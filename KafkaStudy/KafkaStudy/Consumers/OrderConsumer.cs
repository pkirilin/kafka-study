using JetBrains.Annotations;
using KafkaStudy.Infrastructure;
using KafkaStudy.Infrastructure.Messaging;
using Microsoft.EntityFrameworkCore;

namespace KafkaStudy.Consumers;

[UsedImplicitly]
public class OrderConsumer(AppDbContext db, ILogger<OrderConsumer> logger) : ITypedConsumer<Contracts.Order>
{
    public async Task<bool> Consume(TypedMessage<Contracts.Order> message, CancellationToken cancellationToken)
    {
        var currentVersion = await db.Orders
            .AsNoTracking()
            .Where(o => o.Id == message.Value.Id)
            .Select(o => o.Version)
            .SingleOrDefaultAsync(cancellationToken);
                
        if (message.Value.Version <= currentVersion)
        {
            logger.LogInformation("Skipping message: {Message}", message.RawValue);
            return false;
        }

        await Task.Delay(1000, cancellationToken);
                
        logger.LogInformation(
            "Consumed message: Key = {Key}, Value = {Value}, Offset = {Offset}",
            message.Key,
            message.RawValue,
            message.Offset);
        
        return true;
    }
}