using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace SAVER_MDDS_POSTGRES.Parsers.Interfaces
{
    public interface IMessageParserFactory
    {
        Task<object> Parse(string rawMessage);
    }
}
