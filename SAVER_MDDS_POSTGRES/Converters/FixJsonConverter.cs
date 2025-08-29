using Newtonsoft.Json;
using SAVER_MDDS_POSTGRES.Parsers.FIX;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace SAVER_MDDS_POSTGRES.Converters
{
    // Lớp này chịu trách nhiệm chuyển đổi từ FIXMessageModel sang chuỗi JSON
    public class FixJsonConverter
    {
        public string Fix2Json(FIXMessageModel fixModel)
        {
            // Sử dụng Dictionary để tạo đối tượng trung gian
            var jsonObject = new Dictionary<string, string>();
            foreach (var field in fixModel.Fields)
            {
                // mapping giữa Tag (số) và Tên thuộc tính (chuỗi)
                var propertyName = GetPropertyNameForTag(field.Key);
                if (!string.IsNullOrEmpty(propertyName))
                {
                    jsonObject[propertyName] = field.Value;
                }
            }
            return JsonConvert.SerializeObject(jsonObject, Formatting.Indented);
        }

        private string GetPropertyNameForTag(int tag)
        {
            switch (tag)
            {
                case 8: return "BeginString";
                case 9: return "BodyLength";
                case 35: return "MsgType";
                case 34: return "MsgSeqNum";
                case 49: return "SenderCompID";
                case 56: return "TargetCompID";
                case 52: return "SendingTime";
                case 55: return "Symbol";
                case 37: return "OrderID";
                case 31: return "Price";
                case 32: return "Quantity";
                case 60: return "TransactTime";
                case 54: return "Side";
                // Thêm các tag của Security Definition
                case 30001: return "MarketID";
                case 20004: return "BoardID";
                default: return null; // Trả về null nếu không tìm thấy tag
            }
        }
    }
}
