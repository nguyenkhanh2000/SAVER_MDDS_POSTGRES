using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace SAVER_MDDS_POSTGRES.Services.Interfaces
{
    public interface IMessageService
    {
        Task InsertMessageAsync(object messageObject);
        //Task InsertMessageAsync(string messageContent);
    }
}
