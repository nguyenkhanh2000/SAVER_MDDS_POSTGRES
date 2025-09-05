using SAVER_MDDS_POSTGRES.Data.Models;
using SAVER_MDDS_POSTGRES.Data;
using SAVER_MDDS_POSTGRES.Parsers.FIX;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Channels;
using System.Threading.Tasks;
using Npgsql.Bulk;
using EFCore.BulkExtensions;
using static SAVER_MDDS_POSTGRES.Data.Models.EGlobalConfig;
using System.Globalization;
using System.Text.RegularExpressions;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using NpgsqlTypes;
using System.Diagnostics;
using NetTopologySuite.Index.HPRtree;
using Confluent.Kafka;
using static Microsoft.EntityFrameworkCore.DbLoggerCategory.Database;

namespace SAVER_MDDS_POSTGRES.Workers
{
    public class HsxMessageBatchingWorker : BackgroundService
    {
        private readonly Channel<object> _channelReader;
        private readonly ILogger<HsxMessageBatchingWorker> _logger;
        private readonly IServiceScopeFactory _scopeFactory;

        private const int BatchSize = 5000;
        private static readonly TimeSpan TimeWindow = TimeSpan.FromMilliseconds(1000);

        //Sử dụng IServiceProvider để lấy channel thứ hai đã được đăng ký
        public HsxMessageBatchingWorker(IServiceProvider serviceProvider, ILogger<HsxMessageBatchingWorker> logger, IServiceScopeFactory scopeFactory)
        {
            _channelReader = serviceProvider.GetServices<Channel<object>>().Skip(1).First();
            _logger = logger;
            _scopeFactory = scopeFactory;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            _logger.LogInformation("HsxMessageBatchingWorker bắt đầu.");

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
                    _logger.LogWarning("Hoạt động xử lý batch HSX bị hủy.");
                    if (messages.Count > 0)
                    {
                        await ProcessBatchAsync(messages, stoppingToken);
                    }
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Lỗi không xác định khi xử lý batch tin nhắn HSX.");
                }
            }
            _logger.LogInformation("HsxMessageBatchingWorker đã dừng.");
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
            try
            {
                using (var scope = _scopeFactory.CreateScope())
                {
                    var context = scope.ServiceProvider.GetRequiredService<AppDbContext>();
                    var connection = (NpgsqlConnection)context.Database.GetDbConnection();
                    if (connection.State != System.Data.ConnectionState.Open)
                    {
                        await connection.OpenAsync(stoppingToken);
                    }

                    var groupedMessages = messages.GroupBy(m => m.GetType());

                    foreach (var group in groupedMessages)
                    {
                        var type = group.Key;
                        var items = group.ToList();

                        await (type switch
                        {
                            var t when t == typeof(ESecurityDefinition) => InsertSecurityDefinitionsWithCopyAsync(connection, items.Cast<ESecurityDefinition>().ToList(), stoppingToken),
                            var t when t == typeof(EPrice) => InsertPricesWithCopyAsync(connection, items.Cast<EPrice>().ToList(), stoppingToken),
                            var t when t == typeof(EPriceRecovery) => InsertPriceRecoveryWithCopyAsync(connection, items.Cast<EPriceRecovery>().ToList(), stoppingToken),
                            var t when t == typeof(ESecurityStatus) => InsertSecurityStatusWithCopyAsync(connection, items.Cast<ESecurityStatus>().ToList(), stoppingToken),
                            var t when t == typeof(EIndex) => InsertIndexWithCopyAsync(connection, items.Cast<EIndex>().ToList(), stoppingToken),
                            var t when t == typeof(EInvestorPerIndustry) => InsertInvestorPerIndustryWithCopyAsync(connection, items.Cast<EInvestorPerIndustry>().ToList(), stoppingToken),
                            var t when t == typeof(EInvestorPerSymbol) => InsertInvestorPerSymbolWithCopyAsync(connection, items.Cast<EInvestorPerSymbol>().ToList(), stoppingToken),
                            var t when t == typeof(ETopNMembersPerSymbol) => InsertTopNMembersPerSymbolWithCopyAsync(connection, items.Cast<ETopNMembersPerSymbol>().ToList(), stoppingToken),
                            var t when t == typeof(ESecurityInformationNotification) => InsertSecurityInformationNotificationWithCopyAsync(connection, items.Cast<ESecurityInformationNotification>().ToList(), stoppingToken),
                            var t when t == typeof(ESymbolClosingInformation) => InsertSymbolClosingInformationWithCopyAsync(connection, items.Cast<ESymbolClosingInformation>().ToList(), stoppingToken),
                            var t when t == typeof(EOpenInterest) => InsertOpenInterestWithCopyAsync(connection, items.Cast<EOpenInterest>().ToList(), stoppingToken),
                            var t when t == typeof(EVolatilityInterruption) => InsertVolatilityInterruptionWithCopyAsync(connection, items.Cast<EVolatilityInterruption>().ToList(), stoppingToken),
                            var t when t == typeof(EDeemTradePrice) => InsertDeemTradePriceWithCopyAsync(connection, items.Cast<EDeemTradePrice>().ToList(), stoppingToken),
                            var t when t == typeof(EForeignerOrderLimit) => InsertForeignerOrderLimitWithCopyAsync(connection, items.Cast<EForeignerOrderLimit>().ToList(), stoppingToken),
                            var t when t == typeof(EMarketMakerInformation) => InsertMarketMakerInformationWithCopyAsync(connection, items.Cast<EMarketMakerInformation>().ToList(), stoppingToken),
                            var t when t == typeof(ESymbolEvent) => InsertSymbolEventWithCopyAsync(connection, items.Cast<ESymbolEvent>().ToList(), stoppingToken),
                            var t when t == typeof(EDrvProductEvent) => InsertDrvProductEventWithCopyAsync(connection, items.Cast<EDrvProductEvent>().ToList(), stoppingToken),
                            var t when t == typeof(EIndexConstituentsInformation) => InsertIndexConstituentsInformationWithCopyAsync(connection, items.Cast<EIndexConstituentsInformation>().ToList(), stoppingToken),
                            var t when t == typeof(EETFiNav) => InsertEETFiNavWithCopyAsync(connection, items.Cast<EETFiNav>().ToList(), stoppingToken),
                            var t when t == typeof(EETFiIndex) => InsertETFiIndexWithCopyAsync(connection, items.Cast<EETFiIndex>().ToList(), stoppingToken),
                            var t when t == typeof(EETFTrackingError) => InsertEETFTrackingErrorWithCopyAsync(connection, items.Cast<EETFTrackingError>().ToList(), stoppingToken),
                            var t when t == typeof(ETopNSymbolsWithTradingQuantity) => InsertETopNSymbolsWithTradingQuantityWithCopyAsync(connection, items.Cast<ETopNSymbolsWithTradingQuantity>().ToList(), stoppingToken),
                            var t when t == typeof(ETopNSymbolsWithCurrentPrice) => InsertETopNSymbolsWithCurrentPriceWithCopyAsync(connection, items.Cast<ETopNSymbolsWithCurrentPrice>().ToList(), stoppingToken),
                            var t when t == typeof(ETopNSymbolsWithHighRatioOfPrice) => InsertETopNSymbolsWithHighRatioOfPriceWithCopyAsync(connection, items.Cast<ETopNSymbolsWithHighRatioOfPrice>().ToList(), stoppingToken),
                            var t when t == typeof(ETopNSymbolsWithLowRatioOfPrice) => InsertETopNSymbolsWithLowRatioOfPriceWithCopyAsync(connection, items.Cast<ETopNSymbolsWithLowRatioOfPrice>().ToList(), stoppingToken),
                            var t when t == typeof(ETradingResultOfForeignInvestors) => InsertETradingResultOfForeignInvestorsWithCopyAsync(connection, items.Cast<ETradingResultOfForeignInvestors>().ToList(), stoppingToken),
                            var t when t == typeof(EDisclosure) => InsertEDisclosureWithCopyAsync(connection, items.Cast<EDisclosure>().ToList(), stoppingToken),
                            var t when t == typeof(ERandomEnd) => InsertERandomEndWithCopyAsync(connection, items.Cast<ERandomEnd>().ToList(), stoppingToken),
                            var t when t == typeof(EPriceLimitExpansion) => InsertEPriceLimitExpansionWithCopyAsync(connection, items.Cast<EPriceLimitExpansion>().ToList(), stoppingToken),
                            _ => Task.CompletedTask // Default case, does nothing
                        });

                        // Logging for specific types
                        if (type == typeof(ESecurityDefinition))
                        {
                            _logger.LogInformation($"Đã bulk insert {items.Count} ESecurityDefinition tin nhắn.");
                        }
                        else if (type == typeof(EPrice))
                        {
                            _logger.LogInformation($"Đã bulk insert {items.Count} EPrice tin nhắn.");
                        }
                        else if (type == typeof(EPriceRecovery))
                        {
                            _logger.LogInformation($"Đã bulk insert {items.Count} EPriceRecovery tin nhắn.");
                        }
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Lỗi khi thực hiện bulk insert cho HSX.");
            }
        }
        //private async Task ProcessBatchAsync(List<object> messages, CancellationToken stoppingToken)
        //{
        //    try
        //    {
        //        using (var scope = _scopeFactory.CreateScope())
        //        {
        //            var context = scope.ServiceProvider.GetRequiredService<AppDbContext>();
        //            var connection = (NpgsqlConnection)context.Database.GetDbConnection();
        //            if (connection.State != System.Data.ConnectionState.Open)
        //            {
        //                await connection.OpenAsync(stoppingToken);
        //            }
        //            //1. Nhóm các msg theo typeMsg
        //            var groupedMessages = messages.GroupBy(m => m.GetType());
        //            //2. Duyệt qua từng nhóm và thực hiện bulk insert tương ứng bằng Npgsql COPY
        //            foreach (var group in groupedMessages) 
        //            {
        //                var type = group.Key;
        //                var items = group.ToList();
        //                if (type == typeof(ESecurityDefinition))
        //                {
        //                    var dbSecurityDefinitions = items.Cast<ESecurityDefinition>().ToList();
        //                    await InsertSecurityDefinitionsWithCopyAsync(connection, dbSecurityDefinitions, stoppingToken);
        //                    _logger.LogInformation($"Đã bulk insert {dbSecurityDefinitions.Count} ESecurityDefinition tin nhắn.");
        //                }
        //                else if (type == typeof(EPrice))
        //                {
        //                    var dbPrices = items.Cast<EPrice>().ToList();
        //                    await InsertPricesWithCopyAsync(connection, dbPrices, stoppingToken);
        //                    _logger.LogInformation($"Đã bulk insert {dbPrices.Count} EPrice tin nhắn.");
        //                }
        //                else if (type == typeof(EPriceRecovery)) //msg_f
        //                {
        //                    var dbPriceRecovery = items.Cast<EPriceRecovery>().ToList();
        //                    await InsertPriceRecoveryWithCopyAsync(connection, dbPriceRecovery, stoppingToken);
        //                    _logger.LogInformation($"Đã bulk insert {dbPriceRecovery.Count} EPriceRecovery tin nhắn.");
        //                }
        //                else if (type == typeof(ESecurityStatus))
        //                {
        //                    var dbSecurityStatus = items.Cast<ESecurityStatus>().ToList();
        //                    await InsertSecurityStatusWithCopyAsync(connection, dbSecurityStatus, stoppingToken);

        //                }
        //                else if (type == typeof(EIndex))
        //                {
        //                    var dbIndexs = items.Cast<EIndex>().ToList();
        //                    await InsertIndexWithCopyAsync(connection, dbIndexs, stoppingToken);
        //                }
        //                else if (type == typeof(EInvestorPerIndustry)) //msg_m2
        //                {
        //                    var dbIPerIndustry = items.Cast<EInvestorPerIndustry>().ToList();
        //                    await InsertInvestorPerIndustryWithCopyAsync(connection, dbIPerIndustry, stoppingToken);
        //                }
        //                else if (type == typeof(EInvestorPerSymbol))  //msg_m3 
        //                {
        //                    var dbIPerSymbol = items.Cast<EInvestorPerSymbol>().ToList();
        //                    await InsertInvestorPerSymbolWithCopyAsync(connection, dbIPerSymbol, stoppingToken);
        //                }
        //                else if (type == typeof(ETopNMembersPerSymbol))  //msg_m4
        //                {
        //                    var dbTopNMPSymbol = items.Cast<ETopNMembersPerSymbol>().ToList();
        //                    await InsertTopNMembersPerSymbolWithCopyAsync(connection, dbTopNMPSymbol, stoppingToken);
        //                }
        //                else if (type == typeof(ESecurityInformationNotification))  //msg_m7
        //                {
        //                    var dbSecurityInfoNoti = items.Cast<ESecurityInformationNotification>().ToList();
        //                    await InsertSecurityInformationNotificationWithCopyAsync(connection, dbSecurityInfoNoti, stoppingToken);
        //                }
        //                else if (type == typeof(ESymbolClosingInformation)) //msg_m8
        //                {
        //                    var dbSymbolCI = items.Cast<ESymbolClosingInformation>().ToList();
        //                    await InsertSymbolClosingInformationWithCopyAsync(connection, dbSymbolCI, stoppingToken);
        //                }
        //                else if (type == typeof(EOpenInterest))  //msg_ma
        //                {
        //                    var dbOpenInterest = items.Cast<EOpenInterest>().ToList();
        //                    await InsertOpenInterestWithCopyAsync(connection, dbOpenInterest, stoppingToken);
        //                }
        //                else if (type == typeof(EVolatilityInterruption)) //msg_md ----chua test
        //                {
        //                    var dbVolInterup = items.Cast<EVolatilityInterruption>().ToList();
        //                    await InsertVolatilityInterruptionWithCopyAsync(connection, dbVolInterup, stoppingToken);
        //                }
        //                else if (type == typeof(EDeemTradePrice))  //msg_me
        //                {
        //                    var dbDeemTradePrice = items.Cast<EDeemTradePrice>().ToList();
        //                    await InsertDeemTradePriceWithCopyAsync(connection, dbDeemTradePrice, stoppingToken);
        //                }
        //                else if (type == typeof(EForeignerOrderLimit))  //msg_me
        //                {
        //                    var dbForeignerOL = items.Cast<EForeignerOrderLimit>().ToList();
        //                    await InsertForeignerOrderLimitWithCopyAsync(connection, dbForeignerOL, stoppingToken);
        //                }
        //                else if (type == typeof(EMarketMakerInformation))  //msg_mh
        //                {
        //                    var dbMMInfo = items.Cast<EMarketMakerInformation>().ToList();
        //                    await InsertMarketMakerInformationWithCopyAsync(connection, dbMMInfo, stoppingToken);
        //                }
        //                else if (type == typeof(ESymbolEvent)) //msg_mI
        //                {
        //                    var dbSymbolEvent = items.Cast<ESymbolEvent>().ToList();
        //                    await InsertSymbolEventWithCopyAsync(connection, dbSymbolEvent, stoppingToken);
        //                }
        //                else if (type == typeof(EDrvProductEvent)) //msg_mJ
        //                {
        //                    var dbDrvProductEvent = items.Cast<EDrvProductEvent>().ToList();
        //                    await InsertDrvProductEventWithCopyAsync(connection, dbDrvProductEvent, stoppingToken);
        //                }
        //                else if (type == typeof(EIndexConstituentsInformation))  //msg_ml
        //                {
        //                    var dbIndexCI = items.Cast<EIndexConstituentsInformation>().ToList();
        //                    await InsertIndexConstituentsInformationWithCopyAsync(connection, dbIndexCI, stoppingToken);
        //                }
        //                else if (type == typeof(EETFiNav)) //msg_MM
        //                {
        //                    var dbETFiNav = items.Cast<EETFiNav>().ToList();
        //                    await InsertEETFiNavWithCopyAsync(connection, dbETFiNav, stoppingToken);
        //                }
        //                else if (type == typeof(EETFiIndex))  //msg_MN
        //                {
        //                    var dbETFiIndex = items.Cast<EETFiIndex>().ToList();
        //                    await InsertETFiIndexWithCopyAsync(connection, dbETFiIndex, stoppingToken);
        //                }
        //                else if (type == typeof(EETFTrackingError))  //msg_MO
        //                {
        //                    var dbETFTrackingError = items.Cast<EETFTrackingError>().ToList();
        //                    await InsertEETFTrackingErrorWithCopyAsync(connection, dbETFTrackingError, stoppingToken);
        //                }
        //                else if (type == typeof(ETopNSymbolsWithTradingQuantity))  //msg_MP
        //                {
        //                    var dbTopNSymbolWTQ = items.Cast<ETopNSymbolsWithTradingQuantity>().ToList();
        //                    await InsertETopNSymbolsWithTradingQuantityWithCopyAsync(connection, dbTopNSymbolWTQ, stoppingToken);
        //                }
        //                else if (type == typeof(ETopNSymbolsWithCurrentPrice))  //msg_MQ
        //                {
        //                    var dbTopNSymbolWCP = items.Cast<ETopNSymbolsWithCurrentPrice>().ToList();
        //                    await InsertETopNSymbolsWithCurrentPriceWithCopyAsync(connection, dbTopNSymbolWCP, stoppingToken);
        //                }
        //                else if (type == typeof(ETopNSymbolsWithHighRatioOfPrice))  //msg_MR
        //                {
        //                    var dbTopNSymbolWHRP = items.Cast<ETopNSymbolsWithHighRatioOfPrice>().ToList();
        //                    await InsertETopNSymbolsWithHighRatioOfPriceWithCopyAsync(connection, dbTopNSymbolWHRP, stoppingToken);
        //                }
        //                else if (type == typeof(ETopNSymbolsWithLowRatioOfPrice))  //msg_Ms
        //                {
        //                    var dbTopNSymbolWLRP = items.Cast<ETopNSymbolsWithLowRatioOfPrice>().ToList();
        //                    await InsertETopNSymbolsWithLowRatioOfPriceWithCopyAsync(connection, dbTopNSymbolWLRP, stoppingToken);
        //                }
        //                else if (type == typeof(ETradingResultOfForeignInvestors))  //msg_mt
        //                {
        //                    var dbTradingResultOFI = items.Cast<ETradingResultOfForeignInvestors>().ToList();
        //                    await InsertETradingResultOfForeignInvestorsWithCopyAsync(connection, dbTradingResultOFI, stoppingToken);   
        //                }
        //                else if (type == typeof(EDisclosure))  //msg_mu -- chua test
        //                {
        //                    var dbDisclosure = items.Cast<EDisclosure>().ToList();
        //                    await InsertEDisclosureWithCopyAsync(connection, dbDisclosure, stoppingToken);
        //                }
        //                else if (type == typeof(ERandomEnd))  //msg_mw  --chua test   
        //                {
        //                    var dbRandomEnd = items.Cast<ERandomEnd>().ToList();                                                  
        //                    await InsertERandomEndWithCopyAsync(connection, dbRandomEnd, stoppingToken);
        //                }
        //                else if (type == typeof(EPriceLimitExpansion))  //msg_mx
        //                {
        //                    var dbPriceLimitEx = items.Cast<EPriceLimitExpansion>().ToList();
        //                    await InsertEPriceLimitExpansionWithCopyAsync(connection, dbPriceLimitEx, stoppingToken);
        //                }                        
        //            }
        //        }
        //    }
        //    catch (Exception ex)
        //    {
        //        _logger.LogError(ex, "Lỗi khi thực hiện bulk insert cho HSX.");
        //    }
        //}
        private async Task InsertSecurityDefinitionsWithCopyAsync(NpgsqlConnection connection, List<ESecurityDefinition> definitions, CancellationToken stoppingToken)
        {
            using (var importer = connection.BeginBinaryImport(@"
                COPY public.msg_d
                (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid, msgseqnum,
                    sendingtime, marketid, boardid, totnumreports, securityexchange,
                    symbol, tickercode, symbolshortcode, symbolname, symbolenname,
                    productid, productgrpid, securitygroupid, putorcall, exercisestyle,
                    maturitymonthyear, maturitydate, issuer, issuedate,
                    contractmultiplier, couponrate, currency, listedshares,
                    highlimitprice, lowlimitprice, strikeprice, securitystatus,
                    contractsize, settlmethod, yield, referenceprice, evaluationprice,
                    hgstorderprice, lwstorderprice, prevclosepx, symbolcloseinfopxtype,
                    firsttradingdate, finaltradedate, finalsettledate, listingdate,
                    retriggeringconditioncode, exclasstype, vwap, symboladminstatuscode,
                    symboltradingmethodsc, symboltradingsantionsc, sectortypecode,
                    redumptiondate, checksum, date
                )
                FROM STDIN (FORMAT BINARY)"))
                {
                    foreach (var def in definitions)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        await importer.WriteAsync(def.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)def.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(def.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        //await importer.WriteAsync(def.SendingTime, NpgsqlDbType.Timestamp, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(def.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );

                        await importer.WriteAsync(def.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.BoardID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.TotNumReports, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(def.SecurityExchange, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(def.Symbol, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.TickerCode, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.SymbolShortCode, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.SymbolName, NpgsqlDbType.Text, stoppingToken);
                        await importer.WriteAsync(def.SymbolEnglishName, NpgsqlDbType.Text, stoppingToken);

                        await importer.WriteAsync(def.ProductID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.ProductGrpID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.SecurityGroupID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.PutOrCall, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.ExerciseStyle, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(def.MaturityMonthYear, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.MaturityDate, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.Issuer, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.IssueDate, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(def.ContractMultiplier, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(def.CouponRate, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(def.Currency, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.ListedShares, NpgsqlDbType.Bigint, stoppingToken);

                        await importer.WriteAsync(def.HighLimitPrice, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(def.LowLimitPrice, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(def.StrikePrice, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(def.SecurityStatus, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(def.ContractSize, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(def.SettlMethod, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.Yield, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(def.ReferencePrice, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(def.EvaluationPrice, NpgsqlDbType.Numeric, stoppingToken);

                        await importer.WriteAsync(def.HgstOrderPrice, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(def.LwstOrderPrice, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(def.PrevClosePx, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(def.SymbolCloseInfoPxType, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(def.FirstTradingDate, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.FinalTradeDate, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.FinalSettleDate, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.ListingDate, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(def.RandomEndTriggeringConditionCode, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.ExClassType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.VWAP, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(def.SymbolAdminStatusCode, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.SymbolTradingMethodStatusCode, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(def.SymbolTradingSantionStatusCode, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.SectorTypeCode, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(def.RedumptionDate, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(long.Parse(def.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                }

                    await importer.CompleteAsync(stoppingToken);
                }
        }
        private async Task InsertPricesWithCopyAsync(NpgsqlConnection connection, List<EPrice> prices, CancellationToken stoppingToken)
        {
            var copyCmd = @"
                COPY public.msg_x (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid, 
                    msgseqnum, sendingtime, marketid, boardid, tradingsessionid, 
                    symbol, tradedate, transacttime, totalvolumetraded, grosstradeamt, 
                    selltotorderqty, buytotorderqty, sellvalidordercnt, buyvalidordercnt,
                    bp1, bq1, bp1_noo, bp1_mdey, bp1_mdemms, bp1_mdepno,
                    sp1, sq1, sp1_noo, sp1_mdey, sp1_mdemms, sp1_mdepno,
                    bp2, bq2, bp2_noo, bp2_mdey, bp2_mdemms, bp2_mdepno,
                    sp2, sq2, sp2_noo, sp2_mdey, sp2_mdemms, sp2_mdepno,
                    bp3, bq3, bp3_noo, bp3_mdey, bp3_mdemms, bp3_mdepno,
                    sp3, sq3, sp3_noo, sp3_mdey, sp3_mdemms, sp3_mdepno,
                    bp4, bq4, bp4_noo, bp4_mdey, bp4_mdemms, bp4_mdepno,
                    sp4, sq4, sp4_noo, sp4_mdey, sp4_mdemms, sp4_mdepno,
                    bp5, bq5, bp5_noo, bp5_mdey, bp5_mdemms, bp5_mdepno,
                    sp5, sq5, sp5_noo, sp5_mdey, sp5_mdemms, sp5_mdepno,
                    bp6, bq6, bp6_noo, bp6_mdey, bp6_mdemms, bp6_mdepno,
                    sp6, sq6, sp6_noo, sp6_mdey, sp6_mdemms, sp6_mdepno,
                    bp7, bq7, bp7_noo, bp7_mdey, bp7_mdemms, bp7_mdepno,
                    sp7, sq7, sp7_noo, sp7_mdey, sp7_mdemms, sp7_mdepno,
                    bp8, bq8, bp8_noo, bp8_mdey, bp8_mdemms, bp8_mdepno,
                    sp8, sq8, sp8_noo, sp8_mdey, sp8_mdemms, sp8_mdepno,
                    bp9, bq9, bp9_noo, bp9_mdey, bp9_mdemms, bp9_mdepno,
                    sp9, sq9, sp9_noo, sp9_mdey, sp9_mdemms, sp9_mdepno,
                    bp10, bq10, bp10_noo, bp10_mdey, bp10_mdemms, bp10_mdepno,
                    sp10, sq10, sp10_noo, sp10_mdey, sp10_mdemms, sp10_mdepno,
                    mp, mq, op, lp, hp, checksum, date
                ) FROM STDIN (FORMAT BINARY)";

            using (var importer = connection.BeginBinaryImport(copyCmd))
            {
                foreach (var price in prices)
                {
                    await importer.StartRowAsync(stoppingToken);

                    // Các field cơ bản
                    await importer.WriteAsync(price.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync((int)price.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(price.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(price.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(price.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(price.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(
                            DateTime.ParseExact(price.SendingTime, "yyyyMMdd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );
                    await importer.WriteAsync(price.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(price.BoardID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(price.TradingSessionID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(price.Symbol, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(DateTime.ParseExact(price.TradeDate, "yyyyMMdd", CultureInfo.InvariantCulture), NpgsqlDbType.Timestamp, stoppingToken);
                    await importer.WriteAsync(price.TransactTime, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.TotalVolumeTraded), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.GrossTradeAmt), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellTotOrderQty), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyTotOrderQty), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellValidOrderCnt), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyValidOrderCnt), NpgsqlDbType.Bigint, stoppingToken);

                    // Bid/Ask level 1
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice1), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyQuantity1), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.BuyPrice1_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice1_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice1_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice1), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellQuantity1), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.SellPrice1_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice1_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice1_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    // Bid/Ask level 2
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice2), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyQuantity2), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.BuyPrice2_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice2_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice2_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice2), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellQuantity2), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.SellPrice2_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice2_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice2_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    // Bid/Ask level 3
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice3), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyQuantity3), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.BuyPrice3_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice3_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice3_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice3), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellQuantity3), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.SellPrice3_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice3_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice3_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    // Bid/Ask level 4
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice4), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyQuantity4), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.BuyPrice4_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice4_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice4_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice4), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellQuantity4), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.SellPrice4_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice4_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice4_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    // Bid/Ask level 5
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice5), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyQuantity5), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.BuyPrice5_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice5_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice5_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice5), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellQuantity5), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.SellPrice5_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice5_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice5_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    // Bid/Ask level 6
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice6), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyQuantity6), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.BuyPrice6_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice6_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice6_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice6), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellQuantity6), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.SellPrice6_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice6_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice6_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    // Bid/Ask level 7
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice7), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyQuantity7), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.BuyPrice7_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice7_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice7_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice7), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellQuantity7), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.SellPrice7_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice7_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice7_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    // Bid/Ask level 8
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice8), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyQuantity8), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.BuyPrice8_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice8_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice8_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice8), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellQuantity8), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.SellPrice8_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice8_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice8_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    // Bid/Ask level 9
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice9), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyQuantity9), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.BuyPrice9_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice9_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice9_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice9), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellQuantity9), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.SellPrice9_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice9_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice9_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    // Bid/Ask level 10
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice10), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyQuantity10), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.BuyPrice10_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice10_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.BuyPrice10_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice10), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellQuantity10), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)price.SellPrice10_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice10_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.SellPrice10_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    await importer.WriteAsync(ToDbNullIfInvalid(price.MatchPrice), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.MatchQuantity), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.OpenPrice), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.LowestPrice), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(price.HighestPrice), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(long.Parse(price.CheckSum)), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                }

                await importer.CompleteAsync(stoppingToken);
            }
        }
        private async Task InsertPriceRecoveryWithCopyAsync(NpgsqlConnection connection, List<EPriceRecovery> pRecovery, CancellationToken stoppingToken)
        {
            var copyCmd = @"
                COPY public.msg_w (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid, 
                    msgseqnum, sendingtime, marketid, boardid, tradingsessionid, symbol, 
                    opnpx, trdsessnhighpx, trdsessnlowpx, symbolcloseinfopx, opnpxyld, 
                    trdsessnhighpxyld, trdsessnlowpxyld, clspxyld, totalvolumetraded, grosstradeamt, 
                    selltotorderqty, buytotorderqty, sellvalidordercnt, buyvalidordercnt, 
                    bp1, bq1, bp1_noo, bp1_mdey, bp1_mdemms, bp1_mdepno, 
                    sp1, sq1, sp1_noo, sp1_mdey, sp1_mdemms, sp1_mdepno, 
                    bp2, bq2, bp2_noo, bp2_mdey, bp2_mdemms, bp2_mdepno, 
                    sp2, sq2, sp2_noo, sp2_mdey, sp2_mdemms, sp2_mdepno, 
                    bp3, bq3, bp3_noo, bp3_mdey, bp3_mdemms, bp3_mdepno, 
                    sp3, sq3, sp3_noo, sp3_mdey, sp3_mdemms, sp3_mdepno, 
                    bp4, bq4, bp4_noo, bp4_mdey, bp4_mdemms, bp4_mdepno, 
                    sp4, sq4, sp4_noo, sp4_mdey, sp4_mdemms, sp4_mdepno, 
                    bp5, bq5, bp5_noo, bp5_mdey, bp5_mdemms, bp5_mdepno, 
                    sp5, sq5, sp5_noo, sp5_mdey, sp5_mdemms, sp5_mdepno, 
                    bp6, bq6, bp6_noo, bp6_mdey, bp6_mdemms, bp6_mdepno, 
                    sp6, sq6, sp6_noo, sp6_mdey, sp6_mdemms, sp6_mdepno, 
                    bp7, bq7, bp7_noo, bp7_mdey, bp7_mdemms, bp7_mdepno, 
                    sp7, sq7, sp7_noo, sp7_mdey, sp7_mdemms, sp7_mdepno, 
                    bp8, bq8, bp8_noo, bp8_mdey, bp8_mdemms, bp8_mdepno, 
                    sp8, sq8, sp8_noo, sp8_mdey, sp8_mdemms, sp8_mdepno, 
                    bp9, bq9, bp9_noo, bp9_mdey, bp9_mdemms, bp9_mdepno, 
                    sp9, sq9, sp9_noo, sp9_mdey, sp9_mdemms, sp9_mdepno, 
                    bp10, bq10, bp10_noo, bp10_mdey, bp10_mdemms, bp10_mdepno, 
                    sp10, sq10, sp10_noo, sp10_mdey, sp10_mdemms, sp10_mdepno, 
                    checksum, date
                ) FROM STDIN (FORMAT BINARY)";
            using (var importer = connection.BeginBinaryImport(copyCmd))
            {
                foreach(var pR in pRecovery)
                {
                    await importer.StartRowAsync(stoppingToken);

                    await importer.WriteAsync(pR.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync((int)pR.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(pR.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(pR.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(pR.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(pR.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(
                        DateTime.ParseExact(pR.SendingTime, "yyyyMMdd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                        NpgsqlDbType.Timestamp,
                        stoppingToken);
                    await importer.WriteAsync(pR.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(pR.BoardID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(pR.TradingSessionID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(pR.Symbol, NpgsqlDbType.Varchar, stoppingToken);

                    await importer.WriteAsync(ToDbNullIfInvalid(pR.OpnPx), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.TrdSessnHighPx), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.TrdSessnLowPx), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SymbolCloseInfoPx), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.OpnPxYld), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.TrdSessnHighPxYld), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.TrdSessnLowPxYld), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.ClsPxYld), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.TotalVolumeTraded), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.GrossTradeAmt), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellTotOrderQty), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyTotOrderQty), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellValidOrderCnt), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyValidOrderCnt), NpgsqlDbType.Bigint, stoppingToken);

                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice1), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyQuantity1), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.BuyPrice1_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice1_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice1_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice1), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellQuantity1), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.SellPrice1_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice1_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice1_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice2), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyQuantity2), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.BuyPrice2_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice2_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice2_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice2), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellQuantity2), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.SellPrice2_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice2_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice2_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice3), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyQuantity3), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.BuyPrice3_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice3_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice3_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice3), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellQuantity3), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.SellPrice3_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice3_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice3_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice4), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyQuantity4), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.BuyPrice4_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice4_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice4_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice4), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellQuantity4), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.SellPrice4_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice4_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice4_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice5), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyQuantity5), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.BuyPrice5_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice5_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice5_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice5), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellQuantity5), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.SellPrice5_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice5_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice5_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice6), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyQuantity6), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.BuyPrice6_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice6_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice6_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice6), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellQuantity6), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.SellPrice6_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice6_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice6_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice7), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyQuantity7), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.BuyPrice7_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice7_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice7_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice7), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellQuantity7), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.SellPrice7_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice7_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice7_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice8), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyQuantity8), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.BuyPrice8_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice8_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice8_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice8), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellQuantity8), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.SellPrice8_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice8_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice8_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice9), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyQuantity9), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.BuyPrice9_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice9_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice9_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice9), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellQuantity9), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.SellPrice9_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice9_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice9_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice10), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyQuantity10), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.BuyPrice10_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice10_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.BuyPrice10_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice10), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellQuantity10), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid((long)pR.SellPrice10_NOO), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice10_MDEY), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(pR.SellPrice10_MDEMMS), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Integer, stoppingToken);

                    await importer.WriteAsync(long.Parse(pR.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                }
                await importer.CompleteAsync(stoppingToken);
            }
        }
        private async Task InsertSecurityStatusWithCopyAsync(NpgsqlConnection connection, List<ESecurityStatus> status, CancellationToken stoppingToken)
        {
            var copyCmd = @"
                COPY public.msg_f (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid,
                    msgseqnum, sendingtime, marketid, tscprodgrpid, boardid,
                    boardevtid, sessopenclosecode, symbol, tradingsessionid, haltrsncode,
                    productid, checksum, date
                ) FROM STDIN (FORMAT BINARY)";
            using (var importer = connection.BeginBinaryImport(copyCmd))
            {
                foreach(var st in status)
                {
                    await importer.StartRowAsync(stoppingToken);
                    await importer.WriteAsync(st.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync((int)st.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(st.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(st.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(st.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(st.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(
                        DateTime.ParseExact(st.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                        NpgsqlDbType.Timestamp,
                        stoppingToken
                        );
                    await importer.WriteAsync(st.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(st.TscProdGrpId, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(st.BoardID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(st.BoardEvtID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(st.SessOpenCloseCode, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(st.Symbol, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(st.TradingSessionID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(string.IsNullOrEmpty(st.HaltRsnCode)? (object)DBNull.Value: long.Parse(st.HaltRsnCode), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(st.ProductID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(long.Parse(st.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                }
                await importer.CompleteAsync(stoppingToken);
            }
        }
        private async Task InsertIndexWithCopyAsync(NpgsqlConnection connection, List<EIndex> index, CancellationToken stoppingToken)
        {
            var copyCmd = @"
                COPY public.msg_m1 (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid,
                    msgseqnum, sendingtime, marketid, tradingsessionid, marketindexclass,
                    indexstypecode, currency, transacttime, transdate, valueindexes,
                    totalvolumetraded, grosstradeamt, contauctacctrdvol, contauctacctrdval,
                    blktrdacctrdvol, blktrdacctrdval,
                    fluctuationupperlimitic, fluctuationupic, fluctuationsteadinessic,
                    fluctuationdownic, fluctuationlowerlimitic,
                    fluctuationupiv, fluctuationdowniv, fluctuationsteadinessiv,
                    checksum, date
                ) FROM STDIN (FORMAT BINARY)";

            using (var importer = connection.BeginBinaryImport(copyCmd))
            {
                foreach (var id in index)
                {
                    await importer.StartRowAsync(stoppingToken);

                    // varchar fields
                    await importer.WriteAsync(id.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync((int)id.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(id.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(id.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(id.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);

                    // bigint, int, timestamp
                    await importer.WriteAsync((long?)id.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(
                        DateTime.ParseExact(id.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                        NpgsqlDbType.Timestamp,
                        stoppingToken
                        );
                    await importer.WriteAsync(id.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(id.TradingSessionID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(id.MarketIndexClass, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(id.IndexsTypeCode, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(id.Currency, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(id.TransactTime, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(DateTime.SpecifyKind( DateTime.ParseExact(id.TransDate, "dd-MMM-yyyy", CultureInfo.InvariantCulture), DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);

                    // numeric & bigint
                    await importer.WriteAsync(id.ValueIndexes, NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(id.TotalVolumeTraded), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(ToDbNullIfInvalid(id.GrossTradeAmt), NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(id.ContauctAccTrdvol, NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(id.ContauctAccTrdval, NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync(id.BlktrdAccTrdvol, NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(id.BlktrdAccTrdval, NpgsqlDbType.Numeric, stoppingToken);

                    // fluctuation (int + bigint)
                    await importer.WriteAsync((int?)id.FluctuationUpperLimitIssueCount, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync((int?)id.FluctuationUpIssueCount, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync((int?)id.FluctuationSteadinessIssueCount, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync((int?)id.FluctuationDownIssueCount, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync((int?)id.FluctuationLowerLimitIssueCount, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(id.FluctuationUpIssueVolume, NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(id.FluctuationDownIssueVolume, NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(id.FluctuationSteadinessIssueVolume, NpgsqlDbType.Bigint, stoppingToken);

                    // checksum & date
                    await importer.WriteAsync(long.Parse(id.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                }

                await importer.CompleteAsync(stoppingToken);
            }
        }
        private async Task InsertInvestorPerIndustryWithCopyAsync(NpgsqlConnection connection, List<EInvestorPerIndustry> iPerIndustry, CancellationToken stoppingToken)
        {
            var copyCmd = @"
                COPY public.msg_m2 (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid,
                    msgseqnum, sendingtime, marketid, transacttime, marketindexclass,
                    indexstypecode, currency, investcode, sellvolume, selltradeamount,
                    buyvolume, buytradedamount, bondclassc, securitygid,
                    checksum, date
                ) FROM STDIN (FORMAT BINARY)";

            using (var importer = connection.BeginBinaryImport(copyCmd))
            {
                foreach (var iP in iPerIndustry)
                {
                    await importer.StartRowAsync(stoppingToken);

                    // varchar fields
                    await importer.WriteAsync(iP.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync((int)iP.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                    await importer.WriteAsync(iP.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(iP.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(iP.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);

                    // bigint, timestamp
                    await importer.WriteAsync(iP.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(
                        DateTime.ParseExact(iP.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                        NpgsqlDbType.Timestamp,
                        stoppingToken
                    );
                    await importer.WriteAsync(iP.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(iP.TransactTime, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(iP.MarketIndexClass, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(iP.IndexsTypeCode, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(iP.Currency, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(iP.InvestCode, NpgsqlDbType.Varchar, stoppingToken);

                    // numeric & bigint
                    await importer.WriteAsync((long?)iP.SellVolume, NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(iP.SellTradeAmount, NpgsqlDbType.Numeric, stoppingToken);
                    await importer.WriteAsync((long?)iP.BuyVolume, NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(iP.BuyTradedAmount, NpgsqlDbType.Numeric, stoppingToken);

                    // varchar, bigint
                    await importer.WriteAsync(iP.BondClassificationCode, NpgsqlDbType.Varchar, stoppingToken);
                    await importer.WriteAsync(iP.SecurityGroupID, NpgsqlDbType.Varchar, stoppingToken);

                    // checksum & date
                    await importer.WriteAsync(ToDbNullIfInvalid(long.Parse(iP.CheckSum)), NpgsqlDbType.Bigint, stoppingToken);
                    await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                }

                await importer.CompleteAsync(stoppingToken);
            }
        }
        private async Task InsertInvestorPerSymbolWithCopyAsync(NpgsqlConnection connection, List<EInvestorPerSymbol> iPerSymbol, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_m3 (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid,
                    msgseqnum, sendingtime, marketid, symbol, investcode,
                    sellvolume, selltradeamount, buyvolume, buytradedamount,
                    checksum, date
                ) FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var iPS in iPerSymbol)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        // varchar, int
                        await importer.WriteAsync(iPS.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)iPS.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(iPS.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(iPS.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(iPS.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);

                        // bigint, timestamp, varchar
                        await importer.WriteAsync(iPS.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(iPS.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );
                        await importer.WriteAsync(iPS.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(iPS.Symbol, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(iPS.InvestCode, NpgsqlDbType.Varchar, stoppingToken);

                        // bigint + numeric
                        await importer.WriteAsync(iPS.SellVolume, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(iPS.SellTradeAmount, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(iPS.BuyVolume, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(iPS.BuyTradedAmount, NpgsqlDbType.Numeric, stoppingToken);

                        // checksum + date
                        await importer.WriteAsync(ToDbNullIfInvalid(long.Parse(iPS.CheckSum)), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex) 
            {
                _logger.LogError(ex, "InsertInvestorPerSymbolWithCopyAsync error");
            }
        }
        private async Task InsertTopNMembersPerSymbolWithCopyAsync(NpgsqlConnection connection, List<ETopNMembersPerSymbol> eTopNMPSymbol, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_m4 (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid,
                    msgseqnum, sendingtime, marketid, symbol, totnumreports,
                    sellrankseq, sellmemberno, sellvolume, selltradeamount,
                    buyrankseq, buymemberno, buyvolume, buytradedamount,
                    checksum, date
                ) FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var eTopNM in eTopNMPSymbol)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        // varchar + int
                        await importer.WriteAsync(eTopNM.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)eTopNM.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eTopNM.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTopNM.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTopNM.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);

                        // bigint, timestamp, varchar
                        await importer.WriteAsync(eTopNM.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(eTopNM.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );
                        await importer.WriteAsync(eTopNM.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTopNM.Symbol, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTopNM.TotNumReports, NpgsqlDbType.Bigint, stoppingToken);

                        // sell info
                        await importer.WriteAsync((int?)eTopNM.SellRankSeq, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eTopNM.SellMemberNo, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTopNM.SellVolume, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(eTopNM.SellTradeAmount, NpgsqlDbType.Numeric, stoppingToken);

                        // buy info
                        await importer.WriteAsync((int?)eTopNM.BuyRankSeq, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eTopNM.BuyMemberNo, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTopNM.BuyVolume, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(eTopNM.BuyTradedAmount, NpgsqlDbType.Numeric, stoppingToken);

                        // checksum + date
                        await importer.WriteAsync(ToDbNullIfInvalid(long.Parse(eTopNM.CheckSum)), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertTopNMembersPerSymbolWithCopyAsync error");
            }
        }
        private async Task InsertSecurityInformationNotificationWithCopyAsync(NpgsqlConnection connection, List<ESecurityInformationNotification> eSecurityIN, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_m7 (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid,
                    msgseqnum, sendingtime, marketid, boardid, symbol,
                    referenceprice, highlimitprice, lowlimitprice, evaluationprice,
                    hgstorderprice, lwstorderprice, listedshares, exclasstype,
                    checksum, date
                ) FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var SIN in eSecurityIN)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        // varchar + int
                        await importer.WriteAsync(SIN.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)SIN.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(SIN.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(SIN.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(SIN.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);

                        // bigint, timestamp
                        await importer.WriteAsync((long?)SIN.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(SIN.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );

                        // market info
                        await importer.WriteAsync(SIN.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(SIN.BoardID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(SIN.Symbol, NpgsqlDbType.Varchar, stoppingToken);

                        //// prices (numeric)
                        await importer.WriteAsync(SIN.ReferencePrice, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(SIN.HighLimitPrice, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(SIN.LowLimitPrice, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(SIN.EvaluationPrice, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(SIN.HgstOrderPrice, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(SIN.LwstOrderPrice, NpgsqlDbType.Numeric, stoppingToken);

                        //// shares + exclasstype
                        await importer.WriteAsync(SIN.ListedShares, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(SIN.ExClassType, NpgsqlDbType.Varchar, stoppingToken);

                        //// checksum, date
                        await importer.WriteAsync(ToDbNullIfInvalid(long.Parse(SIN.CheckSum)), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertSecurityInformationNotificationWithCopyAsync error");
            }
        }
        private async Task InsertSymbolClosingInformationWithCopyAsync(NpgsqlConnection connection, List<ESymbolClosingInformation> eSymbolCI, CancellationToken stoppingToken) 
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_m8 (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid,
                    msgseqnum, sendingtime, marketid, boardid, symbol,
                    symbolcloseinfopx, symbolcloseinfoyield, symbolcloseinfopxtype,
                    checksum, date
                ) FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var sCI in eSymbolCI)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        // varchar + int
                        await importer.WriteAsync(sCI.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)sCI.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(sCI.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(sCI.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(sCI.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);

                        // bigint, timestamp
                        await importer.WriteAsync(sCI.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(sCI.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );
                        // market + board + symbol
                        await importer.WriteAsync(sCI.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(sCI.BoardID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(sCI.Symbol, NpgsqlDbType.Varchar, stoppingToken);

                        // close info
                        await importer.WriteAsync(sCI.SymbolCloseInfoPx, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(sCI.SymbolCloseInfoYield, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(sCI.SymbolCloseInfoPxType, NpgsqlDbType.Varchar, stoppingToken);

                        // checksum + date
                        await importer.WriteAsync(long.Parse(sCI.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertSymbolClosingInformationWithCopyAsync error");
            }
        }
        private async Task InsertOpenInterestWithCopyAsync(NpgsqlConnection connection, List<EOpenInterest> eOpenInterest, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_ma (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid,
                    msgseqnum, sendingtime, marketid, symbol, tradedate,
                    openinterestqty, settlementprice, checksum, date
                )
                FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var eOI in eOpenInterest)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        await importer.WriteAsync(eOI.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)eOI.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eOI.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eOI.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eOI.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(eOI.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(eOI.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );
                        await importer.WriteAsync(eOI.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eOI.Symbol, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.ParseExact(eOI.TradeDate, "dd-MMM-yyyy", CultureInfo.InvariantCulture), DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);

                        await importer.WriteAsync((double)eOI.OpenInterestQty, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(DBNull.Value, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(long.Parse(eOI.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertOpenInterestWithCopyAsync error");
            }
        }
        private async Task InsertVolatilityInterruptionWithCopyAsync(NpgsqlConnection connection, List<EVolatilityInterruption> eVolInterup, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_md (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid,
                    msgseqnum, sendingtime, marketid, boardid, symbol,
                    vitypecode, vikindcode, staticvibaseprice, dynamicvibaseprice, viprice,
                    staticvidispartiyratio, dynamicvidispartiyratio, checksum, date
                )
                FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var eVI in eVolInterup)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        await importer.WriteAsync(eVI.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)eVI.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eVI.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eVI.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eVI.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(eVI.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(eVI.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );
                        await importer.WriteAsync(eVI.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eVI.BoardID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eVI.Symbol, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(eVI.VITypeCode, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eVI.VIKindCode, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eVI.StaticVIBasePrice, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(eVI.DynamicVIBasePrice, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(eVI.VIPrice, NpgsqlDbType.Numeric, stoppingToken);

                        await importer.WriteAsync(eVI.StaticVIDispartiyRatio, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(eVI.DynamicVIDispartiyRatio, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(long.Parse(eVI.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertVolatilityInterruptionWithCopyAsync error");
            }
        }
        private async Task InsertDeemTradePriceWithCopyAsync(NpgsqlConnection connection, List<EDeemTradePrice> eDeemTradePrice, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_me (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid,
                    msgseqnum, sendingtime, marketid, boardid, symbol,
                    expectedtradepx, expectedtradeqty, expectedtradeyield,
                    checksum, date
                )
                FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var eDTP in eDeemTradePrice)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        await importer.WriteAsync(eDTP.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)eDTP.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eDTP.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eDTP.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eDTP.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(eDTP.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(eDTP.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );
                        await importer.WriteAsync(eDTP.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eDTP.BoardID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eDTP.Symbol, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(eDTP.ExpectedTradePx, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(eDTP.ExpectedTradeQty, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(eDTP.ExpectedTradeYield, NpgsqlDbType.Numeric, stoppingToken);

                        await importer.WriteAsync(long.Parse(eDTP.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertDeemTradePriceWithCopyAsync error");
            }
        }
        private async Task InsertForeignerOrderLimitWithCopyAsync(NpgsqlConnection connection, List<EForeignerOrderLimit> eForeignerOrderLimit, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_mf (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid,
                    msgseqnum, sendingtime, marketid, symbol,
                    foreignerbuyposblqty, foreignerorderlimitqty,
                    checksum, date
                )
                FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var eFOL in eForeignerOrderLimit)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        await importer.WriteAsync(eFOL.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)eFOL.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eFOL.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eFOL.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eFOL.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(eFOL.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(eFOL.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );
                        await importer.WriteAsync(eFOL.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eFOL.Symbol, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(eFOL.ForeignerBuyPosblQty, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(eFOL.ForeignerOrderLimitQty, NpgsqlDbType.Bigint, stoppingToken);

                        await importer.WriteAsync(long.Parse(eFOL.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertForeignerOrderLimitWithCopyAsync error");
            }
        }
        private async Task InsertMarketMakerInformationWithCopyAsync(NpgsqlConnection connection, List<EMarketMakerInformation> eMMInformation, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_mh (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid,
                    msgseqnum, sendingtime, marketid,
                    marketmakercontractcode, memberno,
                    checksum, date
                ) FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var eMM in eMMInformation)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        await importer.WriteAsync(eMM.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)eMM.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eMM.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eMM.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eMM.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(eMM.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(eMM.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );

                        await importer.WriteAsync(eMM.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eMM.MarketMakerContractCode, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eMM.MemberNo, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(long.Parse(eMM.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertMarketMakerInformationWithCopyAsync error");
            }
        }
        private async Task InsertSymbolEventWithCopyAsync(NpgsqlConnection connection, List<ESymbolEvent> eSymbolEvent, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_mi (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid,
                    msgseqnum, sendingtime, marketid, symbol,
                    eventkindcode, eventoccurrencereasoncode,
                    eventstartdate, eventenddate,
                    checksum, date
                )
                FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var eSE in eSymbolEvent)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        await importer.WriteAsync(eSE.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)eSE.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eSE.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eSE.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eSE.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(eSE.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(eSE.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );
                        await importer.WriteAsync(eSE.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eSE.Symbol, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(eSE.EventKindCode, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eSE.EventOccurrenceReasonCode, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eSE.EventStartDate, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eSE.EventEndDate, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(long.Parse(eSE.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertSymbolEventWithCopyAsync error");
            }
        }
        private async Task InsertDrvProductEventWithCopyAsync(NpgsqlConnection connection, List<EDrvProductEvent> eDrvProductEvent, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_mj (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid,
                    msgseqnum, sendingtime, productid,
                    eventkindcode, eventoccurrencereasoncode,
                    eventstartdate, eventenddate,
                    checksum, date
                ) FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var eDPE in eDrvProductEvent)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        await importer.WriteAsync(eDPE.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)eDPE.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eDPE.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eDPE.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eDPE.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(eDPE.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(eDPE.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );

                        await importer.WriteAsync(eDPE.ProductID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eDPE.EventKindCode, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eDPE.EventOccurrenceReasonCode, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eDPE.EventStartDate, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eDPE.EventEndDate, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(long.Parse(eDPE.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertDrvProductEventWithCopyAsync error");
            }
        }
        private async Task InsertIndexConstituentsInformationWithCopyAsync(NpgsqlConnection connection, List<EIndexConstituentsInformation> eIndexCI, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_ml (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid,
                    msgseqnum, sendingtime, marketid,
                    marketindexclass, indexstypecode, currency,
                    idxname, idxenglishname,
                    totalmsgno, currentmsgno,
                    symbol, checksum, date
                ) FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var eICI in eIndexCI)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        await importer.WriteAsync(eICI.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)eICI.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eICI.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eICI.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eICI.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync((long?)eICI.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(eICI.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );

                        await importer.WriteAsync(eICI.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eICI.MarketIndexClass, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eICI.IndexsTypeCode, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eICI.Currency, NpgsqlDbType.Varchar, stoppingToken);

                        await importer.WriteAsync(eICI.IdxName, NpgsqlDbType.Text, stoppingToken);
                        await importer.WriteAsync(eICI.IdxEnglishName, NpgsqlDbType.Text, stoppingToken);

                        await importer.WriteAsync(eICI.TotalMsgNo, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(eICI.CurrentMsgNo, NpgsqlDbType.Bigint, stoppingToken);

                        await importer.WriteAsync(eICI.Symbol, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(long.Parse(eICI.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertIndexConstituentsInformationWithCopyAsync error");
            }
        }
        private async Task InsertEETFiNavWithCopyAsync(NpgsqlConnection connection, List<EETFiNav> eETFiNav, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_mm (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid,
                    msgseqnum, sendingtime, marketid, symbol,
                    transacttime, inavvalue,
                    checksum, date
                ) FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var eETF in eETFiNav)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        await importer.WriteAsync(eETF.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)eETF.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eETF.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eETF.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eETF.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eETF.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);

                        await importer.WriteAsync(
                            DateTime.ParseExact(eETF.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );

                        await importer.WriteAsync(eETF.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eETF.Symbol, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eETF.TransactTime, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eETF.iNAVvalue, NpgsqlDbType.Numeric, stoppingToken);

                        await importer.WriteAsync(long.Parse(eETF.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertEETFiNavWithCopyAsync error");
            }
        }
        private async Task InsertETFiIndexWithCopyAsync(NpgsqlConnection connection, List<EETFiIndex> eETFiIndex, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_mn (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid,
                    msgseqnum, sendingtime, marketid, symbol,
                    transacttime, valuesindexes,
                    checksum, date
                ) FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var eETFI in eETFiIndex)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        // BeginString, BodyLength, MsgType, SenderCompID, TargetCompID
                        await importer.WriteAsync(eETFI.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)eETFI.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eETFI.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eETFI.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eETFI.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eETFI.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);

                        await importer.WriteAsync(
                            DateTime.ParseExact(eETFI.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );
                        await importer.WriteAsync(eETFI.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eETFI.Symbol, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eETFI.TransactTime, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eETFI.ValueIndexes, NpgsqlDbType.Numeric, stoppingToken);

                        await importer.WriteAsync(long.Parse(eETFI.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertETFiIndexWithCopyAsync error");
            }
        }
        private async Task InsertEETFTrackingErrorWithCopyAsync(NpgsqlConnection connection, List<EETFTrackingError> eETFTrackingError, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_mo (
                    beginstring, bodylength, msgtype, sendercompid, targetcompid,
                    msgseqnum, sendingtime, marketid, symbol,
                    tradedate, trackingerror, disparateratio,
                    checksum, date
                ) FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var eETFTE in eETFTrackingError)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        await importer.WriteAsync(eETFTE.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)eETFTE.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eETFTE.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eETFTE.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eETFTE.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eETFTE.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);

                        await importer.WriteAsync(
                            DateTime.ParseExact(eETFTE.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );
                        await importer.WriteAsync(eETFTE.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eETFTE.Symbol, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.ParseExact(eETFTE.TradeDate, "dd-MMM-yyyy", CultureInfo.InvariantCulture), DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);

                        await importer.WriteAsync(eETFTE.TrackingError, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(eETFTE.DisparateRatio, NpgsqlDbType.Numeric, stoppingToken);

                        await importer.WriteAsync(long.Parse(eETFTE.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertEETFTrackingErrorWithCopyAsync error");
            }
        }
        private async Task InsertETopNSymbolsWithTradingQuantityWithCopyAsync(NpgsqlConnection connection, List<ETopNSymbolsWithTradingQuantity> eTopNSymbolWTQ, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_mp (
                    beginstring,
                    bodylength,
                    msgtype,
                    sendercompid,
                    targetcompid,
                    msgseqnum,
                    sendingtime,
                    marketid,
                    totnumreports,
                    rank,
                    symbol,
                    mdentrysize,
                    checksum,
                    date
                )
                FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var eTNS in eTopNSymbolWTQ)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        await importer.WriteAsync(eTNS.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)eTNS.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eTNS.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNS.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNS.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNS.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);

                        await importer.WriteAsync(
                            DateTime.ParseExact(eTNS.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );

                        await importer.WriteAsync(eTNS.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNS.TotNumReports, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(eTNS.Rank == null ? (int?)null : Convert.ToInt32(eTNS.Rank), NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eTNS.Symbol, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNS.MDEntrySize, NpgsqlDbType.Bigint, stoppingToken);

                        await importer.WriteAsync(long.Parse(eTNS.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertETopNSymbolsWithTradingQuantityWithCopyAsync error");
            }
        }
        private async Task InsertETopNSymbolsWithCurrentPriceWithCopyAsync(NpgsqlConnection connection, List<ETopNSymbolsWithCurrentPrice> eTopNMSymbolWCP, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_mq (
                    beginstring,
                    bodylength,
                    msgtype,
                    sendercompid,
                    targetcompid,
                    msgseqnum,
                    sendingtime,
                    marketid,
                    totnumreports,
                    rank,
                    symbol,
                    mdentrypx,
                    checksum,
                    date
                )
                FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var eTNMS in eTopNMSymbolWCP)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        await importer.WriteAsync(eTNMS.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)eTNMS.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eTNMS.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNMS.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNMS.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNMS.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(eTNMS.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );
                        await importer.WriteAsync(eTNMS.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNMS.TotNumReports, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(eTNMS.Rank == null ? (int?)null : Convert.ToInt32(eTNMS.Rank), NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eTNMS.Symbol, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNMS.MDEntryPx, NpgsqlDbType.Numeric, stoppingToken);

                        await importer.WriteAsync(long.Parse(eTNMS.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertETopNSymbolsWithCurrentPriceWithCopyAsync error");
            }
        }
        private async Task InsertETopNSymbolsWithHighRatioOfPriceWithCopyAsync(NpgsqlConnection connection, List<ETopNSymbolsWithHighRatioOfPrice> eTopNSymbolWHRP, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_mr (
                    beginstring,
                    bodylength,
                    msgtype,
                    sendercompid,
                    targetcompid,
                    msgseqnum,
                    sendingtime,
                    marketid,
                    totnumreports,
                    rank,
                    symbol,
                    pricefluctuationratio,
                    checksum,
                    date
                )
                FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var eTNSW in eTopNSymbolWHRP)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        await importer.WriteAsync(eTNSW.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)eTNSW.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eTNSW.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNSW.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNSW.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNSW.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(eTNSW.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );
                        await importer.WriteAsync(eTNSW.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNSW.TotNumReports, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(eTNSW.Rank == null ? (int?)null : Convert.ToInt32(eTNSW.Rank), NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eTNSW.Symbol, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNSW.PriceFluctuationRatio, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(long.Parse(eTNSW.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertETopNSymbolsWithHighRatioOfPriceWithCopyAsync error");
            }
        }
        private async Task InsertETopNSymbolsWithLowRatioOfPriceWithCopyAsync(NpgsqlConnection connection, List<ETopNSymbolsWithLowRatioOfPrice> eTopNSymbolWLRP, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_ms (
                    beginstring,
                    bodylength,
                    msgtype,
                    sendercompid,
                    targetcompid,
                    msgseqnum,
                    sendingtime,
                    marketid,
                    totnumreports,
                    rank,
                    symbol,
                    pricefluctuationratio,
                    checksum,
                    date
                )
                FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var eTNSW in eTopNSymbolWLRP)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        await importer.WriteAsync(eTNSW.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)eTNSW.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eTNSW.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNSW.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNSW.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNSW.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(eTNSW.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );
                        await importer.WriteAsync(eTNSW.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNSW.TotNumReports, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(eTNSW.Rank == null ? (int?)null : Convert.ToInt32(eTNSW.Rank), NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eTNSW.Symbol, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTNSW.PriceFluctuationRatio, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(long.Parse(eTNSW.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertETopNSymbolsWithLowRatioOfPriceWithCopyAsync error");
            }
        }
        private async Task InsertETradingResultOfForeignInvestorsWithCopyAsync(NpgsqlConnection connection, List<ETradingResultOfForeignInvestors> eTradingResultOFI, CancellationToken stoppingToken) 
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_mt (
                    beginstring,
                    bodylength,
                    msgtype,
                    sendercompid,
                    targetcompid,
                    msgseqnum,
                    sendingtime,
                    marketid,
                    boardid,
                    symbol,
                    tradingsessionid,
                    transacttime,
                    forninvesttypecode,
                    sellvolume,
                    selltradeamount,
                    buyvolume,
                    buytradedamount,
                    sellvolumetotal,
                    selltradeamounttotal,
                    buyvolumetotal,
                    buytradedamounttotal,
                    checksum,
                    date
                )
                FROM STDIN (FORMAT BINARY)";

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var eTROFI in eTradingResultOFI)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        await importer.WriteAsync(eTROFI.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)eTROFI.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eTROFI.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTROFI.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTROFI.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTROFI.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(eTROFI.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );
                        await importer.WriteAsync(eTROFI.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTROFI.BoardID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTROFI.Symbol, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTROFI.TradingSessionID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTROFI.TransactTime, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eTROFI.FornInvestTypeCode, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(ToDbNullIfInvalid(eTROFI.SellVolume), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(ToDbNullIfInvalid(eTROFI.SellTradeAmount), NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(ToDbNullIfInvalid(eTROFI.BuyVolume), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(ToDbNullIfInvalid(eTROFI.BuyTradedAmount), NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(ToDbNullIfInvalid(eTROFI.SellVolumeTotal), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(ToDbNullIfInvalid(eTROFI.SellTradeAmountTotal), NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(ToDbNullIfInvalid(eTROFI.BuyVolumeTotal), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(ToDbNullIfInvalid(eTROFI.BuyTradeAmountTotal), NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(long.Parse(eTROFI.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertETradingResultOfForeignInvestorsWithCopyAsync error");
            }
        }
        private async Task InsertEDisclosureWithCopyAsync(NpgsqlConnection connection, List<EDisclosure> eDisclosure, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_mu (
                    beginstring,
                    bodylength,
                    msgtype,
                    sendercompid,
                    targetcompid,
                    msgseqnum,
                    sendingtime,
                    marketid,
                    securityexchange,
                    symbol,
                    symbolname,
                    disclosureid,
                    totalmsgno,
                    currentmsgno,
                    lanquagecategory,
                    datacategory,
                    publicinformationdate,
                    transmissiondate,
                    processtype,
                    headline,
                    body,
                    checksum,
                    date
                )
                FROM STDIN (FORMAT BINARY)"
                ;

                using (var importer = connection.BeginBinaryImport(copyCmd))
                {
                    foreach (var eD in eDisclosure)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        await importer.WriteAsync(eD.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)eD.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eD.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eD.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eD.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eD.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(eD.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );
                        await importer.WriteAsync(eD.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eD.SecurityExchange, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eD.Symbol, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eD.SymbolName, NpgsqlDbType.Text, stoppingToken);
                        await importer.WriteAsync(eD.DisclosureID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eD.TotalMsgNo, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(eD.CurrentMsgNo, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(eD.LanquageCategory, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eD.DataCategory, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eD.PublicInformationDate, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eD.TransmissionDate, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eD.ProcessType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eD.Headline, NpgsqlDbType.Text, stoppingToken);
                        await importer.WriteAsync(eD.Body, NpgsqlDbType.Text, stoppingToken);
                        await importer.WriteAsync(long.Parse(eD.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertEDisclosureWithCopyAsync error");
            }
        }
        private async Task InsertERandomEndWithCopyAsync(NpgsqlConnection connection, List<ERandomEnd> eRandomEnd, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_mw (
                    beginstring,
                    bodylength,
                    msgtype,
                    sendercompid,
                    targetcompid,
                    msgseqnum,
                    sendingtime,
                    marketid,
                    boardid,
                    symbol,
                    transacttime,
                    reapplyclassification,
                    retentativeexecutionprice,
                    reestimatedhighestprice,
                    reehighestpricedisparater,
                    reestimatedlowestprice,
                    reelowestpricedisparater,
                    latestprice,
                    latestpricedisparateratio,
                    randomendreleasetime,
                    checksum,
                    date
                ) FROM STDIN (FORMAT BINARY)";

                using (var importer = await connection.BeginBinaryImportAsync(copyCmd, stoppingToken))
                {
                    foreach (var eRD in eRandomEnd)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        await importer.WriteAsync(eRD.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)eRD.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(eRD.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eRD.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eRD.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eRD.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(eRD.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );
                        await importer.WriteAsync(eRD.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eRD.BoardID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eRD.Symbol, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eRD.TransactTime, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eRD.RandomEndApplyClassification, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(eRD.RandomEndTentativeExecutionPrice, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(eRD.RandomEndEstimatedHighestPrice, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(eRD.RandomEndEstimatedHighestPriceDisparateRatio, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(eRD.RandomEndEstimatedLowestPrice, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(eRD.RandomEndEstimatedLowestPriceDisparateRatio, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(eRD.LatestPrice, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(eRD.LatestPriceDisparateRatio, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(eRD.RandomEndReleaseTimes, NpgsqlDbType.Timestamp, stoppingToken);
                        await importer.WriteAsync(long.Parse(eRD.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertERandomEndWithCopyAsync error");
            }
        }
        private async Task InsertEPriceLimitExpansionWithCopyAsync(NpgsqlConnection connection, List<EPriceLimitExpansion> ePriceLimitEx, CancellationToken stoppingToken)
        {
            try
            {
                var copyCmd = @"
                COPY public.msg_mx (
                    beginstring,
                    bodylength,
                    msgtype,
                    sendercompid,
                    targetcompid,
                    msgseqnum,
                    sendingtime,
                    marketid,
                    boardid,
                    symbol,
                    highlimitprice,
                    lowlimitprice,
                    pleuplmtstep,
                    plelwlmtstep,
                    checksum,
                    date
                ) FROM STDIN (FORMAT BINARY)";

                using (var importer = await connection.BeginBinaryImportAsync(copyCmd, stoppingToken))
                {
                    foreach (var ePLE in ePriceLimitEx)
                    {
                        await importer.StartRowAsync(stoppingToken);

                        await importer.WriteAsync(ePLE.BeginString, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync((int)ePLE.BodyLength, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(ePLE.MsgType, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(ePLE.SenderCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(ePLE.TargetCompID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(ePLE.MsgSeqNum, NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(
                            DateTime.ParseExact(ePLE.SendingTime, "yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture),
                            NpgsqlDbType.Timestamp,
                            stoppingToken
                            );
                        await importer.WriteAsync(ePLE.MarketID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(ePLE.BoardID, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(ePLE.Symbol, NpgsqlDbType.Varchar, stoppingToken);
                        await importer.WriteAsync(ePLE.HighLimitPrice, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(ePLE.LowLimitPrice, NpgsqlDbType.Numeric, stoppingToken);
                        await importer.WriteAsync(ePLE.PleUpLmtStep, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(ePLE.PleLwLmtStep, NpgsqlDbType.Integer, stoppingToken);
                        await importer.WriteAsync(long.Parse(ePLE.CheckSum), NpgsqlDbType.Bigint, stoppingToken);
                        await importer.WriteAsync(DateTime.SpecifyKind(DateTime.Now, DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);
                    }

                    await importer.CompleteAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "InsertEPriceLimitExpansionWithCopyAsync error");
            }
        }
        private object ToDbNullIfInvalid(long? value)
        {
            return (value.HasValue && (value.Value == -9999999 || value.Value == 0.0000)) ? DBNull.Value : (object?)value;
        }
        private object ToDbNullIfInvalid(decimal? value)
        {
            return (value.HasValue && (value.Value == -9999999 || value.Value == 0)) ? DBNull.Value : (object?)value;
        }
        private object ToDbNullIfInvalid(double? value)
        {
            return (value.HasValue && (value.Value == -9999999 || value.Value == 0.0000)) ? DBNull.Value : (object?)value;
        }
        private TSecurityDefinition MapSecurityDefinition(ESecurityDefinition src)
        {
            return new TSecurityDefinition
            {
                beginstring = src.BeginString,
                bodylength = (int)src.BodyLength,
                msgtype = src.MsgType,
                sendercompid = src.SenderCompID,
                targetcompid = src.TargetCompID,
                msgseqnum = src.MsgSeqNum,
                sendingtime = DateTime.ParseExact(
                    src.SendingTime,
                    "yyyy-MM-dd HH:mm:ss.fff",   // format khớp với chuỗi
                    CultureInfo.InvariantCulture,
                    DateTimeStyles.None
                ),
                //createtime = DateTime.Now,
                marketid = src.MarketID,
                boardid = src.BoardID,
                totnumreports = src.TotNumReports,
                securityexchange = src.SecurityExchange,
                symbol = src.Symbol,
                tickercode = src.TickerCode,
                symbolshortcode = src.SymbolShortCode,
                symbolname = src.SymbolName,
                symbolenname = src.SymbolEnglishName,
                productid = src.ProductID,
                productgrpid = src.ProductGrpID,
                securitygroupid = src.SecurityGroupID,
                putorcall = src.PutOrCall,
                exercisestyle = src.ExerciseStyle,
                maturitymonthyear = src.MaturityMonthYear,
                maturitydate = src.MaturityDate,
                issuer = src.Issuer,
                issuedate = src.IssueDate,
                contractmultiplier = (decimal)(src.ContractMultiplier),
                couponrate = (decimal)(src.CouponRate),
                currency = src.Currency,
                listedshares = src.ListedShares,
                highlimitprice = (decimal)(src.HighLimitPrice),
                lowlimitprice = (decimal)(src.LowLimitPrice),
                strikeprice = (decimal)src.StrikePrice,
                securitystatus = src.SecurityStatus,
                contractsize = (decimal)src.ContractSize,
                settlmethod = src.SettlMethod,
                yield = (decimal)src.Yield,
                referenceprice = (decimal)src.ReferencePrice,
                evaluationprice = (decimal)src.EvaluationPrice,
                hgstorderprice = (decimal)src.HgstOrderPrice,
                lwstorderprice = (decimal)src.LwstOrderPrice,
                prevclosepx = (decimal)src.PrevClosePx,
                symbolcloseinfopxtype = src.SymbolCloseInfoPxType,
                firsttradingdate = src.FirstTradingDate,
                finaltradedate = src.FinalTradeDate,
                finalsettledate = src.FinalSettleDate,
                listingdate = src.ListingDate,
                exclasstype = src.ExClassType,
                vwap = (decimal)src.VWAP,
                symboladminstatuscode = src.SymbolAdminStatusCode,
                symboltradingmethodsc = src.SymbolTradingMethodStatusCode,
                symboltradingsantionsc = src.SymbolTradingSantionStatusCode,
                checksum = src.CheckSum,
                sectortypecode = src.SectorTypeCode,
                redumptiondate = src.RedumptionDate,
            };
        }        
        private TPrice MapPrice(EPrice eP)
        {            
            return new TPrice
            {
                abeginstring = eP.BeginString,
                abodylength = eP.BodyLength,
                amsgtype = eP.MsgType,
                asendercompid = eP.SenderCompID,
                atargetcompid = eP.TargetCompID,
                amsgseqnum = eP.MsgSeqNum,
                asendingtime = DateTime.ParseExact(
                    eP.SendingTime,
                    "yyyyMMdd HH:mm:ss.fff",   // format khớp với chuỗi
                    CultureInfo.InvariantCulture,
                    DateTimeStyles.None
                ),

                acreatetime = DateTime.Now,
                amarketid = eP.MarketID,
                aboardid = eP.BoardID,
                atradingsessionid = eP.TradingSessionID,
                atransacttime = eP.TransactTime,
                asymbol = eP.Symbol,
                atradedate = DateTime.ParseExact(
                    eP.TradeDate,
                    "yyyyMMdd",
                    CultureInfo.InvariantCulture,
                    DateTimeStyles.None
                ),
                atotalvolumetraded = eP.TotalVolumeTraded,
                agrosstradeamt = eP.TotalVolumeTraded,
                aselltotorderqty = eP.TotalVolumeTraded,
                abuytotorderqty = eP.BuyTotOrderQty,
                asellvalidordercnt = eP.SellValidOrderCnt,
                abuyvalidordercnt = eP.BuyValidOrderCnt,
                anodmentries = eP.NoMDEntries,

                abuyprice1 = (decimal)eP.BuyPrice1,
                abuyquantity1 = eP.BuyQuantity1,
                abuyprice1_noo = eP.BuyPrice1_NOO,
                abuyprice1_mdey = (decimal)eP.BuyPrice1_MDEY,
                abuyprice1_mdemms = eP.BuyPrice1_MDEMMS,
                asellprice1 = (decimal)eP.SellPrice1,
                asellquantity1 = eP.SellQuantity1,
                asellprice1_noo = eP.SellPrice1_NOO,
                asellprice1_mdey = (decimal)eP.SellPrice1_MDEY,
                asellprice1_mdemms = eP.SellPrice1_MDEMMS,

                abuyprice2 = (decimal)eP.BuyPrice2,
                abuyquantity2 = eP.BuyQuantity2,
                abuyprice2_noo = eP.BuyPrice2_NOO,
                abuyprice2_mdey = (decimal)eP.BuyPrice2_MDEY,
                abuyprice2_mdemms = eP.BuyPrice2_MDEMMS,
                asellprice2 = (decimal)eP.SellPrice2,
                asellquantity2 = eP.SellQuantity2,
                asellprice2_noo = eP.SellPrice2_NOO,
                asellprice2_mdey = (decimal)eP.SellPrice2_MDEY,
                asellprice2_mdemms = eP.SellPrice2_MDEMMS,

                abuyprice3 = (decimal)eP.BuyPrice3,
                abuyquantity3 = eP.BuyQuantity3,
                abuyprice3_noo = eP.BuyPrice3_NOO,
                abuyprice3_mdey = (decimal)eP.BuyPrice3_MDEY,
                abuyprice3_mdemms = eP.BuyPrice3_MDEMMS,
                asellprice3 = (decimal)eP.SellPrice3,
                asellquantity3 = eP.SellQuantity3,
                asellprice3_noo = eP.SellPrice3_NOO,
                asellprice3_mdey = (decimal)eP.SellPrice3_MDEY,
                asellprice3_mdemms = eP.SellPrice3_MDEMMS,

                abuyprice4 = (decimal)eP.BuyPrice4,
                abuyquantity4 = eP.BuyQuantity4,
                abuyprice4_noo = eP.BuyPrice4_NOO,
                abuyprice4_mdey = (decimal)eP.BuyPrice4_MDEY,
                abuyprice4_mdemms = eP.BuyPrice4_MDEMMS,
                asellprice4 = (decimal)eP.SellPrice4,
                asellquantity4 = eP.SellQuantity4,
                asellprice4_noo = eP.SellPrice4_NOO,
                asellprice4_mdey = (decimal)eP.SellPrice4_MDEY,
                asellprice4_mdemms = eP.SellPrice4_MDEMMS,

                abuyprice5 = (decimal)eP.BuyPrice5,
                abuyquantity5 = eP.BuyQuantity5,
                abuyprice5_noo = eP.BuyPrice5_NOO,
                abuyprice5_mdey = (decimal)eP.BuyPrice5_MDEY,
                abuyprice5_mdemms = eP.BuyPrice5_MDEMMS,
                asellprice5 = (decimal)eP.SellPrice5,
                asellquantity5 = eP.SellQuantity5,
                asellprice5_noo = eP.SellPrice5_NOO,
                asellprice5_mdey = (decimal)eP.SellPrice5_MDEY,
                asellprice5_mdemms = eP.SellPrice5_MDEMMS,

                abuyprice6 = (decimal)eP.BuyPrice6,
                abuyquantity6 = eP.BuyQuantity6,
                abuyprice6_noo = eP.BuyPrice6_NOO,
                abuyprice6_mdey = (decimal)eP.BuyPrice6_MDEY,
                abuyprice6_mdemms = eP.BuyPrice6_MDEMMS,
                asellprice6 = (decimal)eP.SellPrice6,
                asellquantity6 = eP.SellQuantity6,
                asellprice6_noo = eP.SellPrice6_NOO,
                asellprice6_mdey = (decimal)eP.SellPrice6_MDEY,
                asellprice6_mdemms = eP.SellPrice6_MDEMMS,

                abuyprice7 = (decimal)eP.BuyPrice7,
                abuyquantity7 = eP.BuyQuantity7,
                abuyprice7_noo = eP.BuyPrice7_NOO,
                abuyprice7_mdey = (decimal)eP.BuyPrice7_MDEY,
                abuyprice7_mdemms = eP.BuyPrice7_MDEMMS,
                asellprice7 = (decimal)eP.SellPrice7,
                asellquantity7 = eP.SellQuantity7,
                asellprice7_noo = eP.SellPrice7_NOO,
                asellprice7_mdey = (decimal)eP.SellPrice7_MDEY,
                asellprice7_mdemms = eP.SellPrice7_MDEMMS,

                abuyprice8 = (decimal)eP.BuyPrice8,
                abuyquantity8 = eP.BuyQuantity8,
                abuyprice8_noo = eP.BuyPrice8_NOO,
                abuyprice8_mdey = (decimal)eP.BuyPrice8_MDEY,
                abuyprice8_mdemms = eP.BuyPrice8_MDEMMS,
                asellprice8 = (decimal)eP.SellPrice8,
                asellquantity8 = eP.SellQuantity8,
                asellprice8_noo = eP.SellPrice8_NOO,
                asellprice8_mdey = (decimal)eP.SellPrice8_MDEY,
                asellprice8_mdemms = eP.SellPrice8_MDEMMS,

                abuyprice9 = (decimal)eP.BuyPrice9,
                abuyquantity9 = eP.BuyQuantity9,
                abuyprice9_noo = eP.BuyPrice9_NOO,
                abuyprice9_mdey = (decimal)eP.BuyPrice9_MDEY,
                abuyprice9_mdemms = eP.BuyPrice9_MDEMMS,
                asellprice9 = (decimal)eP.SellPrice9,
                asellquantity9 = eP.SellQuantity9,
                asellprice9_noo = eP.SellPrice9_NOO,
                asellprice9_mdey = (decimal)eP.SellPrice9_MDEY,
                asellprice9_mdemms = eP.SellPrice9_MDEMMS,

                abuyprice10 = (decimal)eP.BuyPrice10,
                abuyquantity10 = eP.BuyQuantity10,
                abuyprice10_noo = eP.BuyPrice10_NOO,
                abuyprice10_mdey = (decimal)eP.BuyPrice10_MDEY,
                abuyprice10_mdemms = eP.BuyPrice10_MDEMMS,
                asellprice10 = (decimal)eP.SellPrice10,
                asellquantity10 = eP.SellQuantity10,
                asellprice10_noo = eP.SellPrice10_NOO,
                asellprice10_mdey = (decimal)eP.SellPrice10_MDEY,
                asellprice10_mdemms = eP.SellPrice10_MDEMMS,

                amatchprice = (decimal)eP.MatchPrice,
                amatchquantity = eP.MatchQuantity,
                aopenprice = (decimal)eP.OpenPrice,
                acloseprice = (decimal)eP.ClosePrice,
                ahighestprice = (decimal)eP.HighestPrice,
                alowestprice = (decimal)eP.HighestPrice,
                achecksum = eP.CheckSum,
            }; 
        }
    }
}
