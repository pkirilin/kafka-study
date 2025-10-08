namespace KafkaStudy.Inbox;

public class InboxMessage
{
    public required Guid Id { get; init; }
    public required string Key { get; init; }
    public required string Data { get; init; }
    public required string Type { get; init; }
    public required long Offset { get; init; }
    public required DateTime ReceivedAt { get; init; }
    public required bool Processed { get; set; }
}