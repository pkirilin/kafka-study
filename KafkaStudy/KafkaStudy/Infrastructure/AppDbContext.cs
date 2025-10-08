using KafkaStudy.Inbox;
using KafkaStudy.Orders;
using KafkaStudy.Outbox;
using Microsoft.EntityFrameworkCore;

namespace KafkaStudy.Infrastructure;

public class AppDbContext(DbContextOptions<AppDbContext> options) : DbContext(options)
{
    private const int Utf16OneMbLength = 524288;
    private const int MaxLength = 2048;
    
    public DbSet<Order> Orders { get; init; }
    public DbSet<OutboxMessage> OutboxMessages { get; init; }
    public DbSet<InboxMessage> InboxMessages { get; init; }

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<OutboxMessage>()
            .Property(x => x.Data)
            .HasMaxLength(Utf16OneMbLength);
        
        modelBuilder.Entity<OutboxMessage>()
            .Property(x => x.Type)
            .HasMaxLength(MaxLength);
        
        modelBuilder.Entity<OutboxMessage>()
            .Property(x => x.Error)
            .HasMaxLength(MaxLength);
        
        modelBuilder.Entity<OutboxMessage>()
            .Property(x => x.Topic)
            .HasMaxLength(MaxLength);
        
        modelBuilder.Entity<OutboxMessage>()
            .Property(x => x.Key)
            .HasMaxLength(MaxLength);
            
        modelBuilder.Entity<OutboxMessage>()
            .HasIndex(x => new { x.CreatedAt, x.ProcessedAt })
            .HasFilter($"\"{nameof(OutboxMessage.ProcessedAt)}\" IS NULL");
        
        modelBuilder.Entity<InboxMessage>()
            .Property(x => x.Key)
            .HasMaxLength(MaxLength);
        
        modelBuilder.Entity<InboxMessage>()
            .Property(x => x.Type)
            .HasMaxLength(MaxLength);
        
        modelBuilder.Entity<InboxMessage>()
            .Property(x => x.Data)
            .HasMaxLength(Utf16OneMbLength);
    }
}