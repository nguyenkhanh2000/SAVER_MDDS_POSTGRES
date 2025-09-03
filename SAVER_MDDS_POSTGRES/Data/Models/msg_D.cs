using System;
using System.Collections.Generic;
using System.ComponentModel.DataAnnotations;
using System.ComponentModel.DataAnnotations.Schema;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace SAVER_MDDS_POSTGRES.Data.Models
{
    [Table("msg_d")]
    public class msg_D
    {
        [Key]
        [DatabaseGenerated(DatabaseGeneratedOption.Identity)]
        public int id { get; set; }   

        public string beginstring { get; set; }
        public long? bodylength { get; set; }
        public string msgtype { get; set; }
        public string sendercompid { get; set; }
        public string targetcompid { get; set; }
        public long? msgseqnum { get; set; }
        [Column(TypeName = "timestamp without time zone")]
        public DateTime? sendingtime { get; set; }
        [Column(TypeName = "timestamp without time zone")]
        public DateTime? acreatetime { get; set; }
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
        public string amaturitydate { get; set; }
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
        
    }
}
