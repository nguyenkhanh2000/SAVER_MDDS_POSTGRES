using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace SAVER_MDDS_POSTGRES.Data.Models
{
    public class ForeignTradeModel
    {
        public string Symbol { get; set; }
        public string Side { get; set; }
        public int Quantity { get; set; }
    }
}
