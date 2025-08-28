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

IHost host = Host.CreateDefaultBuilder(args)
    .ConfigureServices((hostContext, services) =>
    {
        // Sử dụng Options Pattern để map cấu hình từ appsettings.json vào các class
        services.Configure<RabbitMQSettings>(hostContext.Configuration.GetSection("RabbitMQ"));
        services.Configure<PostgresSettings>(hostContext.Configuration.GetSection("ConnectionStrings"));

        // Inject IOptions<PostgresSettings> để lấy chuỗi kết nối
        services.AddDbContext<AppDbContext>((serviceProvider, options) =>
        {
            var settings = serviceProvider.GetRequiredService<IOptions<PostgresSettings>>().Value;
            options.UseNpgsql(settings.PostgresConnection);
        });

        // Đăng ký các dịch vụ
        services.AddScoped<IMessageService, MessageService>();
        services.AddHostedService<HnxMessageConsumerWorker>();
        services.AddHostedService<HsxMessageConsumerWorker>();
    })
    .Build();

host.Run();