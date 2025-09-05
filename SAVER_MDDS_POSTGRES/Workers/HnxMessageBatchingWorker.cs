using SAVER_MDDS_POSTGRES.Data.Models;
using SAVER_MDDS_POSTGRES.Data;
using SAVER_MDDS_POSTGRES.Parsers.FIX;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Channels;
using System.Threading.Tasks;
using EFCore.BulkExtensions;
using System.Globalization;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using NpgsqlTypes;
using System.Diagnostics;

namespace SAVER_MDDS_POSTGRES.Workers
{
    //Xử lý batch riêng cho HNX
    public class HnxMessageBatchingWorker : BackgroundService
    {
        private readonly Channel<object> _channelReader;
        private readonly ILogger<HnxMessageBatchingWorker> _logger;
        private readonly IServiceScopeFactory _scopeFactory;

        private const int BatchSize = 5000;
        private static readonly TimeSpan TimeWindow = TimeSpan.FromMilliseconds(1000);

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
                    //1. Nhóm các msg theo typeMsg
                    var groupedMessages = messages.GroupBy(m => m.GetType());
                    //2. Duyệt qua từng nhóm và thực hiện bulk insert tương ứng bằng Npgsql COPY
                    foreach (var group in groupedMessages)
                    {
                        var type = group.Key;
                        var items = group.ToList();
                        if (type == typeof(ESecurityDefinition))
                        {
                            var dbSecurityDefinitions = items.Cast<ESecurityDefinition>().ToList();
                            await InsertSecurityDefinitionsWithCopyAsync(connection, dbSecurityDefinitions, stoppingToken);
                            _logger.LogInformation($"Đã bulk insert {dbSecurityDefinitions.Count} ESecurityDefinition tin nhắn.");
                        }
                        else if (type == typeof(EPrice))
                        {
                            var dbPrices = items.Cast<EPrice>().ToList();
                            await InsertPricesWithCopyAsync(connection, dbPrices, stoppingToken);
                            _logger.LogInformation($"Đã bulk insert {dbPrices.Count} EPrice tin nhắn.");
                        }
                        else if (type == typeof(EPriceRecovery)) //msg_f
                        {
                            var dbPriceRecovery = items.Cast<EPriceRecovery>().ToList();
                            await InsertPriceRecoveryWithCopyAsync(connection, dbPriceRecovery, stoppingToken);
                            _logger.LogInformation($"Đã bulk insert {dbPriceRecovery.Count} EPriceRecovery tin nhắn.");
                        }
                        else if (type == typeof(ESecurityStatus))
                        {
                            var dbSecurityStatus = items.Cast<ESecurityStatus>().ToList();
                            await InsertSecurityStatusWithCopyAsync(connection, dbSecurityStatus, stoppingToken);

                        }
                        else if (type == typeof(EIndex))
                        {
                            var dbIndexs = items.Cast<EIndex>().ToList();
                            await InsertIndexWithCopyAsync(connection, dbIndexs, stoppingToken);
                        }
                        else if (type == typeof(EInvestorPerIndustry)) //msg_m2
                        {
                            var dbIPerIndustry = items.Cast<EInvestorPerIndustry>().ToList();
                            await InsertInvestorPerIndustryWithCopyAsync(connection, dbIPerIndustry, stoppingToken);
                        }
                        else if (type == typeof(EInvestorPerSymbol))  //msg_m3 --chua test
                        {
                            var dbIPerSymbol = items.Cast<EInvestorPerSymbol>().ToList();
                            await InsertInvestorPerSymbolWithCopyAsync(connection, dbIPerSymbol, stoppingToken);
                        }
                        else if (type == typeof(ETopNMembersPerSymbol))  //msg_m4 --chua test
                        {
                            var dbTopNMPSymbol = items.Cast<ETopNMembersPerSymbol>().ToList();
                            await InsertTopNMembersPerSymbolWithCopyAsync(connection, dbTopNMPSymbol, stoppingToken);
                        }
                        else if (type == typeof(ESecurityInformationNotification))  //msg_m7
                        {
                            var dbSecurityInfoNoti = items.Cast<ESecurityInformationNotification>().ToList();
                            await InsertSecurityInformationNotificationWithCopyAsync(connection, dbSecurityInfoNoti, stoppingToken);
                        }
                        else if (type == typeof(ESymbolClosingInformation))
                        {
                            var dbSymbolCI = items.Cast<ESymbolClosingInformation>().ToList();
                            await InsertSymbolClosingInformationWithCopyAsync(connection, dbSymbolCI, stoppingToken);
                        }
                        else if (type == typeof(EOpenInterest))
                        {
                            var dbOpenInterest = items.Cast<EOpenInterest>().ToList();
                            await InsertOpenInterestWithCopyAsync(connection, dbOpenInterest, stoppingToken);
                        }
                        else
                        {
                            //_logger.LogWarning($"Không tìm thấy handler cho loại tin nhắn: {type.Name}.");
                        }
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Lỗi khi thực hiện bulk insert cho HSX.");
            }
        }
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
                foreach (var pR in pRecovery)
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
                foreach (var st in status)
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
                    await importer.WriteAsync(string.IsNullOrEmpty(st.HaltRsnCode) ? (object)DBNull.Value : long.Parse(st.HaltRsnCode), NpgsqlDbType.Bigint, stoppingToken);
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
                    await importer.WriteAsync(DateTime.SpecifyKind(DateTime.ParseExact(id.TransDate, "dd-MMM-yyyy", CultureInfo.InvariantCulture), DateTimeKind.Unspecified), NpgsqlDbType.Timestamp, stoppingToken);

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
                //acreatetime = DateTime.Now,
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
