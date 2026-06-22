using Microsoft.EntityFrameworkCore;

namespace RabbitMQHelloWorldConsumer
{
    public class ApplicationContext : DbContext
    {
        public DbSet<PaymentRequested> PaymentRequesteds => Set<PaymentRequested>();

        protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
        {
            optionsBuilder.UseSqlite("Data Source=payment.db");
        }
    }
}
