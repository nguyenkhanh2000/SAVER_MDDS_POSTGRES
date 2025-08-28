using Manonero.Logger.Kafka.Settings;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace SAVER_MDDS_POSTGRES.Settings
{
    public class KafkaSettings
    {
        public string Brokers { get; set; }
        public string TopicName { get; set; }
        public LoggingSetting LoggingSetting { get; set; }  
    }
}
