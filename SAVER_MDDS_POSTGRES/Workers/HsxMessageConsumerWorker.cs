using RabbitMQ.Client.Events;
using RabbitMQ.Client;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using SAVER_MDDS_POSTGRES.Services.Interfaces;
using Microsoft.Extensions.Options;
using static SAVER_MDDS_POSTGRES.Settings.RabbitMQSetting;
using SAVER_MDDS_POSTGRES.Parsers.Interfaces;
using System.Threading.Channels;
using Confluent.Kafka;

namespace SAVER_MDDS_POSTGRES.Workers
{
    public class HsxMessageConsumerWorker : BackgroundService
    {
        private readonly ILogger<HsxMessageConsumerWorker> _logger;
        private readonly IServiceScopeFactory _scopeFactory;
        private readonly QueueConfig _hsxQueueConfig;
        private readonly IMessageParserFactory _parserFactory;
        private readonly Channel<object> _channelWriter; // Channel riêng cho Hsx
        private IConnection _connection; // Kết nối riêng cho Worker này
        private IModel _channel;

        public HsxMessageConsumerWorker(ILogger<HsxMessageConsumerWorker> logger, IServiceScopeFactory scopeFactory, IOptions<RabbitMQSettings> rabbitMqOptions, IMessageParserFactory parserFactory, IServiceProvider serviceProvider)
        {
            _logger = logger;
            _scopeFactory = scopeFactory;
            _hsxQueueConfig = rabbitMqOptions.Value.HsxQueue;
            _parserFactory = parserFactory;
            // Lấy channel thứ hai đã được đăng ký (HSX)
            _channelWriter = serviceProvider.GetServices<Channel<object>>().Skip(1).First();
        }

        public override Task StartAsync(CancellationToken cancellationToken)
        {
            try
            {
                // Mỗi worker tự tạo ConnectionFactory riêng
                var factory = new ConnectionFactory()
                {
                    HostName = _hsxQueueConfig.HostName,
                    Port = _hsxQueueConfig.Port,
                    UserName = _hsxQueueConfig.Username,
                    Password = _hsxQueueConfig.Password
                };

                // Tạo kết nối và channel
                _connection = factory.CreateConnection();
                _channel = _connection.CreateModel();

                // Khai báo Exchange
                //_channel.ExchangeDeclare(exchange: _hsxQueueConfig.ExchangeName, type: ExchangeType.Direct, durable: true);
                // Khai báo Queue
                //_channel.QueueDeclare(queue: _hsxQueueConfig.QueueName, durable: false, exclusive: false, autoDelete: false, arguments: null);
                // Binding Queue với Exchange
                _channel.QueueBind(queue: _hsxQueueConfig.QueueName, exchange: _hsxQueueConfig.ExchangeName, routingKey: _hsxQueueConfig.RoutingKey);

                _logger.LogInformation("HSX Worker đã kết nối với RabbitMQ và đang chờ tin nhắn.");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Lỗi khi kết nối tới RabbitMQ cho HSX.");
            }

            return base.StartAsync(cancellationToken);
        }

        protected override Task ExecuteAsync(CancellationToken stoppingToken)
        {
            try
            {
                stoppingToken.ThrowIfCancellationRequested();

                var consumer = new EventingBasicConsumer(_channel);
                consumer.Received += async (model, ea) =>
                {
                    var body = ea.Body.ToArray();
                    var message = Encoding.UTF8.GetString(body);
                    //_logger.LogInformation($"Nhận tin nhắn từ HSX: {message}");

                    await ProcessMessageAsync(message);

                    _channel.BasicAck(deliveryTag: ea.DeliveryTag, multiple: false);
                };

                _channel.BasicConsume(queue: _hsxQueueConfig.QueueName, autoAck: false, consumer: consumer);
                return Task.CompletedTask;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "consumer ExecuteAsync");
                return Task.CompletedTask;  
            }
            
        }

        private async Task ProcessMessageAsync(string message)
        {
            try
            {
                var parsedObject = await _parserFactory.Parse(message);
                if (parsedObject != null)
                {
                    await _channelWriter.Writer.WriteAsync(parsedObject);
                }
                else
                {
                    //_logger.LogWarning($"Không thể parse tin nhắn: {message}");
                }
                // Sử dụng factory để lấy parser phù hợp dựa trên nội dung message
                //var parsedObject = await _parserFactory.Parse(message);
                //if (parsedObject != null)
                //{
                //    using (var scope = _scopeFactory.CreateScope())
                //    {
                //        var messageService = scope.ServiceProvider.GetRequiredService<IMessageService>();
                //        // Gửi object đã được parse vào service để lưu trữ
                //        await messageService.InsertMessageAsync(parsedObject);
                //    }
                //}
                //else
                //{
                //    _logger.LogWarning($"Không thể parse tin nhắn: {message}");
                //}
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, $"Lỗi khi xử lý tin nhắn: {message}");
            }
        }

        public override Task StopAsync(CancellationToken cancellationToken)
        {
            _channel?.Close();
            _connection?.Close();
            _logger.LogInformation("HSX Worker đã dừng.");
            return base.StopAsync(cancellationToken);
        }
    }
}
