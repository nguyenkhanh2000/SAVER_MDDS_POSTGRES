using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace SAVER_MDDS_POSTGRES.Parsers.FIX
{
    public class FIXMessageParser
    {
        private const char SOH = '\u0001'; // Dấu phân cách tiêu chuẩn trong FIX
        public object Parse(string rawMessage)
        {
            if (string.IsNullOrEmpty(rawMessage))
            {
                return null;
            }

            var parts = rawMessage.Split(SOH, StringSplitOptions.RemoveEmptyEntries);
            var fixModel = new FIXMessageModel();

            foreach (var part in parts)
            {
                var kvp = part.Split('=');
                if (kvp.Length != 2)
                {
                    continue;
                }

                if (int.TryParse(kvp[0], out int tag))
                {
                    var value = kvp[1];
                    fixModel.Fields[tag] = value;

                    switch (tag)
                    {
                        case 8:
                            fixModel.BeginString = value;
                            break;
                        case 9:
                            fixModel.BodyLength = value;
                            break;
                        case 35:
                            fixModel.MsgType = value;
                            break;
                        case 34:
                            fixModel.MsgSeqNum = value;
                            break;
                        case 49:
                            fixModel.SenderCompID = value;
                            break;
                        case 56:
                            fixModel.TargetCompID = value;
                            break;
                        case 52:
                            fixModel.SendingTime = value;
                            break;
                        case 55:
                            fixModel.Symbol = value;
                            break;
                        case 39:
                            fixModel.OrdStatus = value;
                            break;
                        case 10:
                            fixModel.Checksum = value;
                            break;
                    }
                }
            }

            // Có thể thêm logic kiểm tra tính hợp lệ của message tại đây (ví dụ: kiểm tra Checksum)
            return fixModel;
        }
    }
}
