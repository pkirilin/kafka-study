using KafkaStudy.Constants;
using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace KafkaStudy.Migrations
{
    /// <inheritdoc />
    public partial class AddOutboxMessageTopic : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.AddColumn<string>(
                name: "Topic",
                table: "OutboxMessages",
                type: "character varying(2048)",
                maxLength: 2048,
                nullable: false,
                defaultValue: "");

            migrationBuilder.Sql(
                $"""
                UPDATE "OutboxMessages" SET "Topic" = '{KafkaTopics.Order}'
                """);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropColumn(
                name: "Topic",
                table: "OutboxMessages");
        }
    }
}
