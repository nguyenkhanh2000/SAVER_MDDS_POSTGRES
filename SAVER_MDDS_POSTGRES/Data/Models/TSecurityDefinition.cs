using System;
using System.Collections.Generic;
using System.ComponentModel.DataAnnotations.Schema;
using System.ComponentModel.DataAnnotations;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace SAVER_MDDS_POSTGRES.Data.Models
{
    [Table("msg_d")]
    public class TSecurityDefinition
    {
        [Key]
        [DatabaseGenerated(DatabaseGeneratedOption.Identity)]
        public long id { get; set; }

        public string beginstring { get; set; }
        public int? bodylength { get; set; }
        public string msgtype { get; set; }
        public string sendercompid { get; set; }
        public string targetcompid { get; set; }
        public long? msgseqnum { get; set; }
        [Column(TypeName = "timestamp without time zone")]
        public DateTime? sendingtime { get; set; }
        //[Column(TypeName = "timestamp without time zone")]
        //public DateTime? acreatetime { get; set; }
        public string marketid { get; set; }
        public string boardid { get; set; }
        public long? totnumreports { get; set; }
        public string securityexchange { get; set; }
        public string symbol { get; set; }

        [Required]   // vì NOT NULL
        public string tickercode { get; set; }

        public string symbolshortcode { get; set; }
        public string symbolname { get; set; }
        public string symbolenname { get; set; }
        public string productid { get; set; }
        public string productgrpid { get; set; }
        public string securitygroupid { get; set; }
        public string putorcall { get; set; }
        public string exercisestyle { get; set; }
        public string maturitymonthyear { get; set; }
        public string maturitydate { get; set; }
        public string issuer { get; set; }
        public string issuedate { get; set; }
        public decimal? contractmultiplier { get; set; }
        public decimal? couponrate { get; set; }
        public string currency { get; set; }
        public long? listedshares { get; set; }
        public decimal? highlimitprice { get; set; }
        public decimal? lowlimitprice { get; set; }
        public decimal? strikeprice { get; set; }
        public string securitystatus { get; set; }
        public decimal? contractsize { get; set; }
        public string settlmethod { get; set; }
        public decimal? yield { get; set; }
        public decimal? referenceprice { get; set; }
        public decimal? evaluationprice { get; set; }
        public decimal? hgstorderprice { get; set; }
        public decimal? lwstorderprice { get; set; }
        public decimal? prevclosepx { get; set; }
        public string symbolcloseinfopxtype { get; set; }
        public string firsttradingdate { get; set; }
        public string finaltradedate { get; set; }
        public string finalsettledate { get; set; }
        public string listingdate { get; set; }
        public string retriggeringconditioncode { get; set; }
        public string exclasstype { get; set; }
        public decimal? vwap { get; set; }
        public string symboladminstatuscode { get; set; }
        public string symboltradingmethodsc { get; set; }
        public string symboltradingsantionsc { get; set; }
        public string checksum { get; set; }
        public string sectortypecode { get; set; }
        public string redumptiondate { get; set; }
        public DateTime? date {  get; set; }
        //[Key]
        //[DatabaseGenerated(DatabaseGeneratedOption.Identity)]
        //public int id { get; set; }   // thêm PK giả để EF Core không báo lỗi

        //public string abeginstring { get; set; }
        //public long? abodylength { get; set; }
        //public string amsgtype { get; set; }
        //public string asendercompid { get; set; }
        //public string atargetcompid { get; set; }
        //public long? amsgseqnum { get; set; }
        //[Column(TypeName = "timestamp without time zone")]
        //public DateTime? asendingtime { get; set; }
        //[Column(TypeName = "timestamp without time zone")]
        //public DateTime? acreatetime { get; set; }
        //public string amarketid { get; set; }
        //public string aboardid { get; set; }
        //public long? atotnumreports { get; set; }
        //public string asecurityexchange { get; set; }
        //public string asymbol { get; set; }

        //[Required]   // vì NOT NULL
        //public string atickercode { get; set; }

        //public string asymbolshortcode { get; set; }
        //public string asymbolname { get; set; }
        //public string asymbolenglishname { get; set; }
        //public string aproductid { get; set; }
        //public string aproductgrpid { get; set; }
        //public string asecuritygroupid { get; set; }
        //public string aputorcall { get; set; }
        //public string aexercisestyle { get; set; }
        //public string amaturitymonthyear { get; set; }
        //public string amaturitydate { get; set; }
        //public string aissuer { get; set; }
        //public string aissuedate { get; set; }
        //public decimal? acontractmultiplier { get; set; }
        //public decimal? acouponrate { get; set; }
        //public string acurrency { get; set; }
        //public long? alistedshares { get; set; }
        //public decimal? ahighlimitprice { get; set; }
        //public decimal? alowlimitprice { get; set; }
        //public decimal? astrikeprice { get; set; }
        //public string asecuritystatus { get; set; }
        //public decimal? acontractsize { get; set; }
        //public string asettlmethod { get; set; }
        //public decimal? ayield { get; set; }
        //public decimal? areferenceprice { get; set; }
        //public decimal? aevaluationprice { get; set; }
        //public decimal? ahgstorderprice { get; set; }
        //public decimal? alwstorderprice { get; set; }
        //public decimal? aprevclosepx { get; set; }
        //public string asymbolcloseinfopxtype { get; set; }
        //public string afirsttradingdate { get; set; }
        //public string afinaltradedate { get; set; }
        //public string afinalsettledate { get; set; }
        //public string alistingdate { get; set; }
        //public string aretriggeringconditioncode { get; set; }
        //public string aexclasstype { get; set; }
        //public decimal? avwap { get; set; }
        //public string asymboladminstatuscode { get; set; }
        //public string asymboltradingmethodsc { get; set; }
        //public string asymboltradingsantionsc { get; set; }
        //public string achecksum { get; set; }
        //public string asectortypecode { get; set; }
        //public string aredumptiondate { get; set; }
    }

}
