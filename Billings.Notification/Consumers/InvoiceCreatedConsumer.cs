namespace Billings.Notification.Consumers;

using System.Text.Json;
using Billings.Notification.Models.Events;
using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Models;

public class InvoiceCreatedConsumer : BackgroundService
{
    private readonly ILogger<InvoiceCreatedConsumer> _logger;
    private readonly IConsumer<string, string> _consumer;

    public InvoiceCreatedConsumer(ILogger<InvoiceCreatedConsumer> logger)
    {
        _logger = logger;

        var config = new ConsumerConfig
        {
            BootstrapServers = "localhost:9092",
            GroupId = "notification-service",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true,
            AllowAutoCreateTopics = true
        };

        _consumer = new ConsumerBuilder<string, string>(config).Build();
    }

    protected override Task ExecuteAsync(CancellationToken cancellationToken)
    {
        _logger.LogInformation("✅ InvoiceCreatedConsumer is running");
        return Task.Run(() =>
        {
            _consumer.Subscribe(KafkaTopics.InvoiceCreated);
            _logger.LogInformation("✅ Подписан на топик invoice-created");

            while (!cancellationToken.IsCancellationRequested)
            {
                _logger.LogInformation("⏳ Waiting for messages...");
                try
                {
                    var result = _consumer.Consume(cancellationToken);
                    _logger.LogInformation("📥 Message received: {0}", result.Value);
                    var json = result.Message.Value;

                    var invoiceCreated = JsonSerializer.Deserialize<InvoiceCreated>(json);

                    if (invoiceCreated != null)
                    {
                        _logger.LogInformation("📨 Получено событие: InvoiceId={InvoiceId}, UserId={UserId}, Feature={Feature}, Amount={Amount}",
                            invoiceCreated.InvoiceId,
                            invoiceCreated.UserId,
                            invoiceCreated.Feature,
                            invoiceCreated.Amount);

                        // Здесь можно вызывать сервис отправки уведомлений
                    }
                    else
                    {
                        _logger.LogWarning("⚠️ Не удалось десериализовать сообщение: {Json}", json);
                    }
                }
                catch (ConsumeException ex)
                {
                    _logger.LogError(ex, "Ошибка при получении сообщения из Kafka");
                }
                catch (JsonException ex)
                {
                    _logger.LogError(ex, "Ошибка при десериализации JSON");
                }
            }

        }, cancellationToken);
    }

    public override void Dispose()
    {
        _consumer.Close();
        _consumer.Dispose();
        base.Dispose();
    }
}
