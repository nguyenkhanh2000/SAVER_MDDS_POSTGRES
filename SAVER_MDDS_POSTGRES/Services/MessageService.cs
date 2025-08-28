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

        public MessageService(AppDbContext context)
        {
            _context = context;
        }

        public async Task InsertMessageAsync(string messageContent)
        {
            var message = new MessageModel
            {
                Content = messageContent,
                ReceivedAt = DateTime.UtcNow
            };

            _context.Messages.Add(message);
            await _context.SaveChangesAsync();
        }
    }
}
