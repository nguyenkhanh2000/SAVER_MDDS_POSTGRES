using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace SAVER_MDDS_POSTGRES.Parsers.FIX
{
    public class FIXMessageModel
    {
        public string BeginString { get; set; } // Tag 8
        public string BodyLength { get; set; }  // Tag 9
        public string MsgType { get; set; }     // Tag 35
        public string MsgSeqNum { get; set; }   // Tag 34
        public string SenderCompID { get; set; } // Tag 49
        public string TargetCompID { get; set; } // Tag 56
        public string SendingTime { get; set; } // Tag 52
        public string Symbol { get; set; }      // Tag 55
        public string OrdStatus { get; set; }   // Tag 39
        public string Checksum { get; set; }    // Tag 10
        public Dictionary<int, string> Fields { get; set; } = new Dictionary<int, string>();
    }
}
