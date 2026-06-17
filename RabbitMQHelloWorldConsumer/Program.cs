using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
using System.Text.Json;

namespace RabbitMQHelloWorldConsumer
{
    internal class Program
    {
        static async Task Main(string[] args)
        {
            string exchangeName = "FuckingExchange";
            string queueName = "FuckingQueue";
            string routingKey = "FuckingExchangeWithFuckingQueue";

            ConnectionFactory factory = new()
            {
                UserName = "guest",
                Password = "guest",
                HostName = "localhost",
                Port = 5672,
            };

            IConnection connection = await factory.CreateConnectionAsync();

            IChannel channel = await connection.CreateChannelAsync();

            await channel.ExchangeDeclareAsync(exchangeName, ExchangeType.Direct);
            await channel.QueueDeclareAsync(queueName, false, false, false, null);
            await channel.QueueBindAsync(queueName, exchangeName, routingKey, null);
            await channel.BasicQosAsync(0, 10, false);

            var consumer = new AsyncEventingBasicConsumer(channel);
            consumer.ReceivedAsync += async (ch, ea) =>
            {
                var message = JsonSerializer.Deserialize<Message>(ea.Body.Span);
                
                Console.WriteLine($"Id: {message.Id}, Text: {message.Text}, Created At: {message.CreatedAt}");
                await channel.BasicAckAsync(ea.DeliveryTag, false);
            };
            await channel.BasicConsumeAsync(queueName, false, consumer);

            Console.ReadLine();

            await channel.QueuePurgeAsync(queueName);
            await channel.QueueDeleteAsync(queueName, false, false);

            await channel.CloseAsync();
            await connection.CloseAsync();
            await channel.DisposeAsync();
            await connection.DisposeAsync();
        }
    }

    record Message
    {
        public Guid Id { get; set; }
        public string Text { get; set; }
        public DateTime CreatedAt { get; set; }
    }
}
