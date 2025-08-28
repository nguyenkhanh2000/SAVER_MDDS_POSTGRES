using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using SAVER_MDDS_POSTGRES.Services.Interfaces;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Channels;
using System.Threading.Tasks;
using static SAVER_MDDS_POSTGRES.Settings.RabbitMQSetting;
using IModel = RabbitMQ.Client.IModel;

namespace SAVER_MDDS_POSTGRES.Workers
{
    public class HnxMessageConsumerWorker : BackgroundService
    {
        private readonly ILogger<HnxMessageConsumerWorker> _logger;
        private readonly IServiceScopeFactory _scopeFactory;
        private readonly QueueConfig _hnxQueueConfig;
        private IConnection _connection; // Kết nối riêng cho Worker này
        private IModel _channel;

        public HnxMessageConsumerWorker(ILogger<HnxMessageConsumerWorker> logger, IServiceScopeFactory scopeFactory, IOptions<RabbitMQSettings> rabbitMqOptions)
        {
            _logger = logger;
            _scopeFactory = scopeFactory;
            _hnxQueueConfig = rabbitMqOptions.Value.HnxQueue;
        }

        public override Task StartAsync(CancellationToken cancellationToken)
        {
            try
            {
                // Mỗi worker tự tạo ConnectionFactory riêng
                var factory = new ConnectionFactory()
                {
                    HostName = _hnxQueueConfig.HostName,
                    Port = _hnxQueueConfig.Port,
                    UserName = _hnxQueueConfig.Username,
                    Password = _hnxQueueConfig.Password
                };

                // Tạo kết nối và channel
                _connection = factory.CreateConnection();
                _channel = _connection.CreateModel();

                // Khai báo Exchange
                //_channel.ExchangeDeclare(exchange: _hnxQueueConfig.ExchangeName, type: ExchangeType.Fanout);
                // Khai báo Queue
                //_channel.QueueDeclare(queue: _hnxQueueConfig.QueueName, durable: true);
                // Binding Queue với Exchange
                _channel.QueueBind(queue: _hnxQueueConfig.QueueName, exchange: _hnxQueueConfig.ExchangeName, routingKey: _hnxQueueConfig.RoutingKey);

                _logger.LogInformation("HNX Worker đã kết nối với RabbitMQ và đang chờ tin nhắn.");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Lỗi khi kết nối tới RabbitMQ cho HNX.");
            }

            return base.StartAsync(cancellationToken);
        }

        protected override Task ExecuteAsync(CancellationToken stoppingToken)
        {
            stoppingToken.ThrowIfCancellationRequested();

            var consumer = new EventingBasicConsumer(_channel);
            consumer.Received += async (model, ea) =>
            {
                var body = ea.Body.ToArray();
                var message = Encoding.UTF8.GetString(body);
                _logger.LogInformation($"Nhận tin nhắn từ HNX: {message}");

                using (var scope = _scopeFactory.CreateScope())
                {
                    var messageService = scope.ServiceProvider.GetRequiredService<IMessageService>();
                    await messageService.InsertMessageAsync(message);
                }

                _channel.BasicAck(deliveryTag: ea.DeliveryTag, multiple: false);
            };

            _channel.BasicConsume(queue: _hnxQueueConfig.QueueName, autoAck: false, consumer: consumer);
            return Task.CompletedTask;
        }

        public override Task StopAsync(CancellationToken cancellationToken)
        {
            _channel?.Close();
            _connection?.Close();
            _logger.LogInformation("HNX Worker đã dừng.");
            return base.StopAsync(cancellationToken);
        }
    }
}
