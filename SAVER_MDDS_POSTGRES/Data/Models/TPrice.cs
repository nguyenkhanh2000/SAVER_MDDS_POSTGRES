using System;
using System.Collections.Generic;
using System.ComponentModel.DataAnnotations.Schema;
using System.ComponentModel.DataAnnotations;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Microsoft.EntityFrameworkCore;

namespace SAVER_MDDS_POSTGRES.Data.Models
{
    [Table("tprice")]
    public class TPrice
    {
        [Key]
        [DatabaseGenerated(DatabaseGeneratedOption.Identity)]
        public int id { get; set; }   

        public string abeginstring { get; set; }
        public long? abodylength { get; set; }
        public string amsgtype { get; set; }
        public string asendercompid { get; set; }
        public string atargetcompid { get; set; }
        public long? amsgseqnum { get; set; }
        [Column(TypeName = "timestamp without time zone")]
        public DateTime? asendingtime { get; set; }
        [Column(TypeName = "timestamp without time zone")]
        public DateTime? acreatetime { get; set; }
        public string amarketid { get; set; }
        public string aboardid { get; set; }
        public string atradingsessionid { get; set; }
        public string atransacttime { get; set; }
        [Required]
        public string asymbol { get; set; }
        [Column(TypeName = "timestamp without time zone")]
        public DateTime? atradedate { get; set; }
        public long? atotalvolumetraded { get; set; }
        public decimal? agrosstradeamt { get; set; }
        public long? aselltotorderqty { get; set; }
        public long? abuytotorderqty { get; set; }
        public long? asellvalidordercnt { get; set; }
        public long? abuyvalidordercnt { get; set; }
        public long? anodmentries { get; set; }

        // Buy/Sell Price Levels
        public decimal? abuyprice1 { get; set; }
        public long? abuyquantity1 { get; set; }
        public long? abuyprice1_noo { get; set; }
        public decimal? abuyprice1_mdey { get; set; }
        public long? abuyprice1_mdemms { get; set; }
        public decimal? asellprice1 { get; set; }
        public long? asellquantity1 { get; set; }
        public long? asellprice1_noo { get; set; }
        public decimal? asellprice1_mdey { get; set; }
        public long? asellprice1_mdemms { get; set; }

        public decimal? abuyprice2 { get; set; }
        public long? abuyquantity2 { get; set; }
        public long? abuyprice2_noo { get; set; }
        public decimal? abuyprice2_mdey { get; set; }
        public long? abuyprice2_mdemms { get; set; }
        public decimal? asellprice2 { get; set; }
        public long? asellquantity2 { get; set; }
        public long? asellprice2_noo { get; set; }
        public decimal? asellprice2_mdey { get; set; }
        public long? asellprice2_mdemms { get; set; }

        public decimal? abuyprice3 { get; set; }
        public long? abuyquantity3 { get; set; }
        public long? abuyprice3_noo { get; set; }
        public decimal? abuyprice3_mdey { get; set; }
        public long? abuyprice3_mdemms { get; set; }
        public decimal? asellprice3 { get; set; }
        public long? asellquantity3 { get; set; }
        public long? asellprice3_noo { get; set; }
        public decimal? asellprice3_mdey { get; set; }
        public long? asellprice3_mdemms { get; set; }

        public decimal? abuyprice4 { get; set; }
        public long? abuyquantity4 { get; set; }
        public long? abuyprice4_noo { get; set; }
        public decimal? abuyprice4_mdey { get; set; }
        public long? abuyprice4_mdemms { get; set; }
        public decimal? asellprice4 { get; set; }
        public long? asellquantity4 { get; set; }
        public long? asellprice4_noo { get; set; }
        public decimal? asellprice4_mdey { get; set; }
        public long? asellprice4_mdemms { get; set; }

        public decimal? abuyprice5 { get; set; }
        public long? abuyquantity5 { get; set; }
        public long? abuyprice5_noo { get; set; }
        public decimal? abuyprice5_mdey { get; set; }
        public long? abuyprice5_mdemms { get; set; }
        public decimal? asellprice5 { get; set; }
        public long? asellquantity5 { get; set; }
        public long? asellprice5_noo { get; set; }
        public decimal? asellprice5_mdey { get; set; }
        public long? asellprice5_mdemms { get; set; }

        public decimal? abuyprice6 { get; set; }
        public long? abuyquantity6 { get; set; }
        public long? abuyprice6_noo { get; set; }
        public decimal? abuyprice6_mdey { get; set; }
        public long? abuyprice6_mdemms { get; set; }
        public decimal? asellprice6 { get; set; }
        public long? asellquantity6 { get; set; }
        public long? asellprice6_noo { get; set; }
        public decimal? asellprice6_mdey { get; set; }
        public long? asellprice6_mdemms { get; set; }

        public decimal? abuyprice7 { get; set; }
        public long? abuyquantity7 { get; set; }
        public long? abuyprice7_noo { get; set; }
        public decimal? abuyprice7_mdey { get; set; }
        public long? abuyprice7_mdemms { get; set; }
        public decimal? asellprice7 { get; set; }
        public long? asellquantity7 { get; set; }
        public long? asellprice7_noo { get; set; }
        public decimal? asellprice7_mdey { get; set; }
        public long? asellprice7_mdemms { get; set; }

        public decimal? abuyprice8 { get; set; }
        public long? abuyquantity8 { get; set; }
        public long? abuyprice8_noo { get; set; }
        public decimal? abuyprice8_mdey { get; set; }
        public long? abuyprice8_mdemms { get; set; }
        public decimal? asellprice8 { get; set; }
        public long? asellquantity8 { get; set; }
        public long? asellprice8_noo { get; set; }
        public decimal? asellprice8_mdey { get; set; }
        public long? asellprice8_mdemms { get; set; }

        public decimal? abuyprice9 { get; set; }
        public long? abuyquantity9 { get; set; }
        public long? abuyprice9_noo { get; set; }
        public decimal? abuyprice9_mdey { get; set; }
        public long? abuyprice9_mdemms { get; set; }
        public decimal? asellprice9 { get; set; }
        public long? asellquantity9 { get; set; }
        public long? asellprice9_noo { get; set; }
        public decimal? asellprice9_mdey { get; set; }
        public long? asellprice9_mdemms { get; set; }

        public decimal? abuyprice10 { get; set; }
        public long? abuyquantity10 { get; set; }
        public long? abuyprice10_noo { get; set; }
        public decimal? abuyprice10_mdey { get; set; }
        public long? abuyprice10_mdemms { get; set; }
        public decimal? asellprice10 { get; set; }
        public long? asellquantity10 { get; set; }
        public long? asellprice10_noo { get; set; }
        public decimal? asellprice10_mdey { get; set; }
        public long? asellprice10_mdemms { get; set; }

        public decimal? amatchprice { get; set; }
        public long? amatchquantity { get; set; }
        public decimal? aopenprice { get; set; }
        public decimal? acloseprice { get; set; }
        public decimal? ahighestprice { get; set; }
        public decimal? alowestprice { get; set; }
        public string achecksum { get; set; }
    }
}
