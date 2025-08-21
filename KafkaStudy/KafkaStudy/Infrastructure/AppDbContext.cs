using KafkaStudy.Orders;
using Microsoft.EntityFrameworkCore;

namespace KafkaStudy.Infrastructure;

public class AppDbContext(DbContextOptions<AppDbContext> options) : DbContext(options)
{
    public DbSet<Order> Orders { get; init; }
}