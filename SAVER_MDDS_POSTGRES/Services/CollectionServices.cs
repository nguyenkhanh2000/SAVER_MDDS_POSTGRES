using Manonero.Logger.Kafka;
using Manonero.Logger.Kafka.Settings;
using SAVER_MDDS_POSTGRES.Settings;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using static System.Runtime.InteropServices.JavaScript.JSType;

namespace SAVER_MDDS_POSTGRES.Services
{
    public static class CollectionServices
    {
        public static IServiceCollection AddKafkaLogger(this IServiceCollection services, LoggingSetting setting, bool isAllowedConsoleLog = false)
        {
            services.AddLogging(config =>
            {
                if (!isAllowedConsoleLog)
                {
                    config.ClearProviders();
                }

                if (setting != null) config.AddKafka(setting);
            });

            return services;
        }
    }
}
