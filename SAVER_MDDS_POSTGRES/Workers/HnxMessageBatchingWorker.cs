using SAVER_MDDS_POSTGRES.Data.Models;
using SAVER_MDDS_POSTGRES.Data;
using SAVER_MDDS_POSTGRES.Parsers.FIX;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace SAVER_MDDS_POSTGRES.Workers
{
    //Xử lý batch riêng cho HNX
    public class HnxMessageBatchingWorker : BackgroundService
    {
        private readonly Channel<object> _channelReader;
        private readonly ILogger<HnxMessageBatchingWorker> _logger;
        private readonly IServiceScopeFactory _scopeFactory;

        private const int BatchSize = 1000;
        private static readonly TimeSpan TimeWindow = TimeSpan.FromSeconds(5);

        public HnxMessageBatchingWorker(IServiceProvider serviceProvider, ILogger<HnxMessageBatchingWorker> logger, IServiceScopeFactory scopeFactory)
        {
            _channelReader = serviceProvider.GetServices<Channel<object>>().First();
            _logger = logger;
            _scopeFactory = scopeFactory;
        }
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            _logger.LogInformation("HnxMessageBatchingWorker bắt đầu.");

            while (!stoppingToken.IsCancellationRequested)
            {
                var messages = new List<object>();
                try
                {
                    await ReadBatchAsync(messages, stoppingToken);

                    if (messages.Count > 0)
                    {
                        await ProcessBatchAsync(messages, stoppingToken);
                    }
                }
                catch (OperationCanceledException)
                {
                    _logger.LogWarning("Hoạt động xử lý batch HNX bị hủy.");
                    if (messages.Count > 0)
                    {
                        await ProcessBatchAsync(messages, stoppingToken);
                    }
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Lỗi không xác định khi xử lý batch tin nhắn HNX.");
                }
            }
            _logger.LogInformation("HnxMessageBatchingWorker đã dừng.");
        }
        private async Task ReadBatchAsync(List<object> messages, CancellationToken stoppingToken)
        {
            var reader = _channelReader.Reader;

            if (!await reader.WaitToReadAsync(stoppingToken))
            {
                return;
            }

            using var timeoutCts = new CancellationTokenSource(TimeWindow);
            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken, timeoutCts.Token);

            while (messages.Count < BatchSize && await reader.WaitToReadAsync(linkedCts.Token))
            {
                if (reader.TryRead(out var message))
                {
                    messages.Add(message);
                }
            }
        }
        private async Task ProcessBatchAsync(List<object> messages, CancellationToken stoppingToken)
        {
            _logger.LogInformation($"Bắt đầu xử lý batch HNX với {messages.Count} tin nhắn.");

            var orderMatches = new List<OrderMatchModel>();
            var foreignTrades = new List<ForeignTradeModel>();
            var securityDefinitions = new List<ESecurityDefinition>();
            var rawMessages = new List<MessageModel>();

            foreach (var msg in messages)
            {
                if (msg is OrderMatchModel om)
                {
                    orderMatches.Add(om);
                }
                else if (msg is ForeignTradeModel ft)
                {
                    foreignTrades.Add(ft);
                }
                else if (msg is ESecurityDefinition es)
                {
                    securityDefinitions.Add(es);
                }
                else if (msg is FIXMessageModel fixMsg)
                {
                    rawMessages.Add(new MessageModel { Content = fixMsg.ToString(), ReceivedAt = DateTime.UtcNow });
                }
                else
                {
                    rawMessages.Add(new MessageModel { Content = msg.ToString(), ReceivedAt = DateTime.UtcNow });
                }
            }

            try
            {
                using (var scope = _scopeFactory.CreateScope())
                {
                    var context = scope.ServiceProvider.GetRequiredService<AppDbContext>();

                    //if (orderMatches.Count > 0)
                    //{
                    //    await context.BulkInsertAsync(orderMatches);
                    //    _logger.LogInformation($"Đã bulk insert {orderMatches.Count} OrderMatch tin nhắn HNX.");
                    //}

                    //if (foreignTrades.Count > 0)
                    //{
                    //    await context.BulkInsertAsync(foreignTrades);
                    //    _logger.LogInformation($"Đã bulk insert {foreignTrades.Count} ForeignTrade tin nhắn HNX.");
                    //}

                    //if (securityDefinitions.Count > 0)
                    //{
                    //    await context.BulkInsertAsync(securityDefinitions);
                    //    _logger.LogInformation($"Đã bulk insert {securityDefinitions.Count} SecurityDefinition tin nhắn HNX.");
                    //}

                    //if (rawMessages.Count > 0)
                    //{
                    //    await context.BulkInsertAsync(rawMessages);
                    //    _logger.LogInformation($"Đã bulk insert {rawMessages.Count} raw tin nhắn HNX.");
                    //}

                    _logger.LogInformation("Hoàn tất xử lý batch HNX.");
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Lỗi khi thực hiện bulk insert cho HNX.");
            }
        }
    }
}
