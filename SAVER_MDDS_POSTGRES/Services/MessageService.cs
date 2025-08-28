using SAVER_MDDS_POSTGRES.Data;
using SAVER_MDDS_POSTGRES.Data.Models;
using SAVER_MDDS_POSTGRES.Services.Interfaces;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace SAVER_MDDS_POSTGRES.Services
{
    public class MessageService : IMessageService
    {
        private readonly AppDbContext _context;
        private readonly ILogger<MessageService> _logger;

        public MessageService(AppDbContext context, ILogger<MessageService> logger)
        {
            _context = context;
            _logger = logger;
        }

        public async Task InsertMessageAsync(string messageContent)
        {
            _logger.LogInformation($"Bắt đầu chèn tin nhắn: {messageContent}");
            try
            {
                var message = new MessageModel
                {
                    Content = messageContent,
                    ReceivedAt = DateTime.UtcNow
                };

                _context.Messages.Add(message);
                await _context.SaveChangesAsync();
                _logger.LogInformation($"Đã chèn tin nhắn thành công: {messageContent}");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, $"Lỗi khi chèn tin nhắn: {messageContent}");
            }
        }
    }
}
