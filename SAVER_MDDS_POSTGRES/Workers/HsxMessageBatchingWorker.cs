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

namespace SAVER_MDDS_POSTGRES.Workers
{
    public class HsxMessageBatchingWorker : BackgroundService
    {
        private readonly Channel<object> _channelReader;
        private readonly ILogger<HsxMessageBatchingWorker> _logger;
        private readonly IServiceScopeFactory _scopeFactory;

        private const int BatchSize = 1000;
        private static readonly TimeSpan TimeWindow = TimeSpan.FromMilliseconds(5000);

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

        //private async Task ProcessBatchAsync(List<object> messages, CancellationToken stoppingToken)
        //{
        //    //_logger.LogInformation($"Bắt đầu xử lý batch HSX với {messages.Count} tin nhắn.");

        //    var securityDefinitions = new List<ESecurityDefinition>();
        //    var prices = new List<EPrice>(); 
        //    foreach (var msg in messages)
        //    {
        //        if (msg is ESecurityDefinition es)
        //        {
        //            securityDefinitions.Add(es);
        //        }
        //        else if(msg is EPrice eP)
        //        {
        //            prices.Add(eP);
        //        }
        //    }
        //    try
        //    {
        //        using (var scope = _scopeFactory.CreateScope())
        //        {
        //            var dbSecurityDefinition = securityDefinitions
        //            .Select(MapSecurityDefinition)
        //            .ToList();
        //            var context = scope.ServiceProvider.GetRequiredService<AppDbContext>();
        //            await context.BulkInsertAsync(dbSecurityDefinition);

        //            var dbPrice = prices
        //                .Select(MapPrice)
        //                .ToList();
        //            await context.BulkInsertAsync(dbPrice);

        //            //_logger.LogInformation("Hoàn tất xử lý batch HSX.");
        //        }
        //    }
        //    catch (Exception ex)
        //    {
        //        _logger.LogError(ex, "Lỗi khi thực hiện bulk insert cho HSX.");
        //    }
        //}
        private async Task ProcessBatchAsync(List<object> messages, CancellationToken stoppingToken)
        {
            try
            {
                using (var scope = _scopeFactory.CreateScope())
                {
                    var context = scope.ServiceProvider.GetRequiredService<AppDbContext>();
                    //1. Nhóm các msg theo typeMsg
                    var groupedMessages = messages.GroupBy(m => m.GetType());
                    //2. Duyệt qua từng nhóm và thực hiện bulk insert tương ứng
                    foreach (var group in groupedMessages) 
                    {
                        var type = group.Key;
                        var items = group.ToList();
                        if (type == typeof(ESecurityDefinition))
                        {
                            var dbSecurityDefinitions = items
                                .Cast<ESecurityDefinition>()
                                .Select(MapSecurityDefinition)
                                .ToList();
                            await context.BulkInsertAsync(dbSecurityDefinitions);
                            //_logger.LogInformation($"Đã bulk insert {dbSecurityDefinitions.Count} ESecurityDefinition tin nhắn.");
                        }
                        else if (type == typeof(EPrice))
                        {
                            var dbPrices = items
                                .Cast<EPrice>()
                                .Select(MapPrice)
                                .ToList();
                            await context.BulkInsertAsync(dbPrices);
                            //_logger.LogInformation($"Đã bulk insert {dbPrices.Count} EPrice tin nhắn.");
                        }
                        else
                        {
                            _logger.LogWarning($"Không tìm thấy handler cho loại tin nhắn: {type.Name}.");
                        }
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Lỗi khi thực hiện bulk insert cho HSX.");
            }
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
        //private TSecurityDefinition MapSecurityDefinition(ESecurityDefinition src)
        //{
        //    return new TSecurityDefinition
        //    {
        //        abeginstring = src.BeginString,
        //        abodylength = src.BodyLength,
        //        amsgtype = src.MsgType,
        //        asendercompid = src.SenderCompID,
        //        atargetcompid = src.TargetCompID,
        //        amsgseqnum = src.MsgSeqNum,
        //        asendingtime = DateTime.ParseExact(
        //            src.SendingTime,
        //            "yyyy-MM-dd HH:mm:ss.fff",   // format khớp với chuỗi
        //            CultureInfo.InvariantCulture,
        //            DateTimeStyles.None
        //        ),
        //        acreatetime = DateTime.Now,
        //        amarketid = src.MarketID,
        //        aboardid = src.BoardID,
        //        atotnumreports = src.TotNumReports,
        //        asecurityexchange = src.SecurityExchange,
        //        asymbol = src.Symbol,
        //        atickercode = src.TickerCode,
        //        asymbolshortcode = src.SymbolShortCode,
        //        asymbolname = src.SymbolName,
        //        asymbolenglishname = src.SymbolEnglishName,
        //        aproductid = src.ProductID,
        //        aproductgrpid = src.ProductGrpID,
        //        asecuritygroupid = src.SecurityGroupID,
        //        aputorcall = src.PutOrCall,
        //        aexercisestyle = src.ExerciseStyle,
        //        amaturitymonthyear = src.MaturityMonthYear,
        //        amaturitydate = src.MaturityDate,
        //        aissuer = src.Issuer,
        //        aissuedate = src.IssueDate,
        //        acontractmultiplier = (decimal)(src.ContractMultiplier),
        //        acouponrate = (decimal)(src.CouponRate),
        //        acurrency = src.Currency,
        //        alistedshares = src.ListedShares,
        //        ahighlimitprice = (decimal)(src.HighLimitPrice),
        //        alowlimitprice = (decimal)(src.LowLimitPrice),
        //        astrikeprice = (decimal)src.StrikePrice,
        //        asecuritystatus = src.SecurityStatus,
        //        acontractsize = (decimal)src.ContractSize,
        //        asettlmethod = src.SettlMethod,
        //        ayield = (decimal)src.Yield,
        //        areferenceprice = (decimal)src.ReferencePrice,
        //        aevaluationprice = (decimal)src.EvaluationPrice,
        //        ahgstorderprice = (decimal)src.HgstOrderPrice,
        //        alwstorderprice = (decimal)src.LwstOrderPrice,
        //        aprevclosepx = (decimal)src.PrevClosePx,
        //        asymbolcloseinfopxtype = src.SymbolCloseInfoPxType,
        //        afirsttradingdate = src.FirstTradingDate,
        //        afinaltradedate = src.FinalTradeDate,
        //        afinalsettledate = src.FinalSettleDate,
        //        alistingdate = src.ListingDate,
        //        aexclasstype = src.ExClassType,
        //        avwap = (decimal)src.VWAP,
        //        asymboladminstatuscode = src.SymbolAdminStatusCode,
        //        asymboltradingmethodsc = src.SymbolTradingMethodStatusCode,
        //        asymboltradingsantionsc = src.SymbolTradingSantionStatusCode,
        //        achecksum = src.CheckSum,
        //        asectortypecode = src.SectorTypeCode,
        //        aredumptiondate = src.RedumptionDate,
        //    };
        //}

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
