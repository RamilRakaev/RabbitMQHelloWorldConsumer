using System.ComponentModel.DataAnnotations;

namespace RabbitMQHelloWorldConsumer
{
    public class PaymentRequested
    {
        [Key]
        public Guid PaymentId { get; set; }
        public string OrderId { get; set; }
        public decimal Amount { get; set; }
        public int Attempt { get; set; }
    }
}
