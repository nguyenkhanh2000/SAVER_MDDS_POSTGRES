using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace SAVER_MDDS_POSTGRES.Settings
{
    public class RabbitMQSetting
    {
        public class RabbitMQSettings
        {
            public QueueConfig HnxQueue { get; set; }
            public QueueConfig HsxQueue { get; set; }
            public int BatchSize { get; set; }  
            public int TIME_DELAY { get; set; }
        }

        public class QueueConfig
        {
            public string HostName { get; set; }
            public int Port { get; set; }
            public string Username { get; set; }
            public string Password { get; set; }
            public string QueueName { get; set; }
            public string ExchangeName { get; set; }
            public string RoutingKey { get; set; }
        }
    }
}
