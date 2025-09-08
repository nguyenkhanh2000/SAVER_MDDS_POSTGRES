using Microsoft.EntityFrameworkCore;
using SAVER_MDDS_POSTGRES.Data.Models;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace SAVER_MDDS_POSTGRES.Data
{
    public class AppDbContext : DbContext
    {
        public AppDbContext(DbContextOptions<AppDbContext> options) : base(options) { }

        //public DbSet<TSecurityDefinition> Messages { get; set; }
        //public DbSet<TSecurityDefinition> SecurityDefinitions { get; set; }
        //public DbSet<TPrice> Prices { get; set; }
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            //modelBuilder.Entity<ESecurityDefinition>().ToTable("SecurityDefinitions");
            //modelBuilder.Entity<TPrice>().HasNoKey();
        }
    }
}
