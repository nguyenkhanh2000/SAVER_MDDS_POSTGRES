//using SAVER_MDDS_POSTGRES;

//var builder = Host.CreateApplicationBuilder(args);
//builder.Services.AddHostedService<Worker>();

//var host = builder.Build();
//host.Run();

// Tạo một Hosted Service
using RabbitMQ.Client;
using SAVER_MDDS_POSTGRES.Data;
using SAVER_MDDS_POSTGRES.Services.Interfaces;
using SAVER_MDDS_POSTGRES.Services;
using SAVER_MDDS_POSTGRES.Workers;
using Npgsql.EntityFrameworkCore.PostgreSQL;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using SAVER_MDDS_POSTGRES.Settings;
using static SAVER_MDDS_POSTGRES.Settings.RabbitMQSetting;
using Manonero.Logger.Kafka.Settings;
using SAVER_MDDS_POSTGRES.Parsers.Interfaces;
using SAVER_MDDS_POSTGRES.Parsers;
using SAVER_MDDS_POSTGRES.Parsers.FIX;
using SAVER_MDDS_POSTGRES.Converters;
using System.Threading.Channels;
using StackExchange.Redis;

IHost host = Host.CreateDefaultBuilder(args)
    .ConfigureServices((hostContext, services) =>
    {
        // Sử dụng Options Pattern để map cấu hình từ appsettings.json vào các class
        services.Configure<RabbitMQSettings>(hostContext.Configuration.GetSection("RabbitMQ"));
        services.Configure<PostgresSettings>(hostContext.Configuration.GetSection("ConnectionStrings"));
        services.Configure<KafkaSettings>(hostContext.Configuration.GetSection("KafkaSettings"));
        services.Configure<RedisSettings>(hostContext.Configuration.GetSection("Redis"));
        services.AddSingleton<IConnectionMultiplexer>(sp =>
        {
            var settings = sp.GetRequiredService<IOptions<RedisSettings>>().Value;
            var connectionString = settings.ConnectionString;
            return ConnectionMultiplexer.Connect(connectionString);
        });
        // Đăng ký Kafka Logger
        var loggingSetting = hostContext.Configuration
        .GetSection("LoggingSetting")
        .Get<LoggingSetting>();
        loggingSetting.AppName = "SAVER_MDDS_POSTGRES_SERVICE";
        services.AddKafkaLogger(loggingSetting, true);

        // Inject IOptions<PostgresSettings> để lấy chuỗi kết nối
        services.AddDbContext<AppDbContext>((serviceProvider, options) =>
        {
            var settings = serviceProvider.GetRequiredService<IOptions<PostgresSettings>>().Value;
            options.UseNpgsql(settings.PostgresConnection);
        });
        // TẠO HAI CHANNEL RIÊNG BIỆT CHO MỖI SÀN
        services.AddSingleton(provider => Channel.CreateUnbounded<object>(new UnboundedChannelOptions { SingleReader = true }));
        services.AddSingleton(provider => Channel.CreateUnbounded<object>(new UnboundedChannelOptions { SingleReader = true }));
        // Đăng ký các dịch vụ
        services.AddScoped<IMessageService, MessageService>();
        services.AddSingleton<FIXMessageParser>();
        services.AddSingleton<FixJsonConverter>();
        services.AddSingleton<IMessageParserFactory, MessageParserFactory>();

        services.AddHostedService<HnxMessageConsumerWorker>();
        services.AddHostedService<HsxMessageConsumerWorker>();
        // ĐĂNG KÝ HAI WORKER XỬ LÝ BATCH RIÊNG BIỆT
        services.AddHostedService<HnxMessageBatchingWorker>();
        services.AddHostedService<HsxMessageBatchingWorker>();
    })
    .Build();

host.Run();