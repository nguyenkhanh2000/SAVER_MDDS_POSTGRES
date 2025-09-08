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
using StackExchange.Redis;
using SAVER_MDDS_POSTGRES.Data.Models;
using System.Net;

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

        IConnectionMultiplexer _redis;

        //debug ~ test
        private long _messageCount = 0;
        private Timer _timer;

        public HsxMessageConsumerWorker(ILogger<HsxMessageConsumerWorker> logger, IServiceScopeFactory scopeFactory, IOptions<RabbitMQSettings> rabbitMqOptions, IMessageParserFactory parserFactory, IServiceProvider serviceProvider, IConnectionMultiplexer redis)
        {
            _logger = logger;
            _scopeFactory = scopeFactory;
            _hsxQueueConfig = rabbitMqOptions.Value.HsxQueue;
            _parserFactory = parserFactory;
            // Lấy channel thứ hai đã được đăng ký (HSX)
            //_channelWriter = serviceProvider.GetServices<Channel<object>>().Skip(1).First();
            _channelWriter = serviceProvider.GetServices<Channel<object>>().First();
            _redis = redis; 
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

                // Đặt timer đo tốc độ consume mỗi 1 giây - debug ~ loadtest
                _timer = new Timer(LogConsumeRate, null, TimeSpan.Zero, TimeSpan.FromSeconds(1));

                var consumer = new EventingBasicConsumer(_channel);
                consumer.Received += async (model, ea) =>
                {
                    var body = ea.Body.ToArray();
                    var message = Encoding.UTF8.GetString(body);
                    //_logger.LogInformation($"Nhận tin nhắn từ HSX: {message}");

                    await ProcessMessageAsync(message);

                    Interlocked.Increment(ref _messageCount); // tăng count khi nhận message - debug ~ loadtest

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
                //else
                //{
                //    _logger.LogWarning($"Không thể parse tin nhắn: {message}");
                //}
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, $"ProcessMessageAsync - Lỗi khi xử lý tin nhắn: {message}");
            }
        }

        public override Task StopAsync(CancellationToken cancellationToken)
        {
            _channel?.Close();
            _connection?.Close();
            _logger.LogInformation("HSX Worker đã dừng.");
            return base.StopAsync(cancellationToken);
        }
        private void LogConsumeRate(object state)
        {
            // Lấy và reset số lượng message đã nhận
            var count = Interlocked.Exchange(ref _messageCount, 0);
            //_logger.LogInformation($"Consumer rate: {count} msg/s");
            SendStatusToMonitor(GetLocalDateTime(), GetLocalIp(), "HSXS5_0RD", (int)count, 1000);
        }
        private async Task SendStatusToMonitor(string strActiveTime, string strIP, string AppName, int intRowCount, long lngDuration)
        {
            try
            {
                string strJsonB = EGlobalConfig.TEMPLATE_JSON_TYPE_STATUS;
                string strAppName = AppName;
                string strRowID = strAppName;
                string strKey = strRowID;
                string strOut = "";

                //tao json
                strJsonB = strJsonB.Replace("(DateTimeMonitor)", DateTime.Now.ToString(EGlobalConfig.FORMAT_DATETIME));
                strJsonB = strJsonB.Replace("(RowID)", strRowID);
                strJsonB = strJsonB.Replace("(StartedTime)", strActiveTime);
                strJsonB = strJsonB.Replace("(ActiveTime)", strActiveTime);
                strJsonB = strJsonB.Replace("(RowCount)", intRowCount.ToString());
                strJsonB = strJsonB.Replace("(DurationFeeder)", lngDuration.ToString());

                try
                {
                    var redisDb = _redis.GetDatabase();
                    var channel = _redis.GetSubscriber();

                    await channel.PublishAsync(EGlobalConfig.m_strChannelMonitor, strJsonB);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "SendStatusToMonitor Redis error");
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "SendStatusToMonitor error");
            }
        }
        private string GetLocalDateTime()
        {
            return DateTime.Now.ToString(EGlobalConfig.DATETIME_MONITOR);
        }
        private string GetLocalIp()
        {
            try
            {
                string hostName = Dns.GetHostName();
                System.Net.IPHostEntry ipE = Dns.GetHostEntry(hostName);
                IPAddress[] ipAddresses = ipE.AddressList;
                foreach (IPAddress ip in ipAddresses)
                {
                    string localIP = ip.ToString();
                    foreach (string ipPrefix in EGlobalConfig.PREFIX_IP_LIST)
                        if (localIP.IndexOf(ipPrefix) != -1)
                            return localIP;
                }
                return EGlobalConfig.UNKNOWN_IP;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "GetLocalIp error");
                return EGlobalConfig.UNKNOWN_IP;
            }
        }
    }
}
