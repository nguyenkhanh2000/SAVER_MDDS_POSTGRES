using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace SAVER_MDDS_POSTGRES.Parsers.Interfaces
{
    public interface IMessageParser
    {
        // Trả về một object chung, có thể là base class hoặc object
        object Parse(string rawMessage);
    }
}
