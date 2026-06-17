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
                var pizza = JsonSerializer.Deserialize<Pizza>(ea.Body.Span);
                var ingredients = string.Join(", ", pizza.Ingredients);
                Console.WriteLine($"Pizza: {ingredients} and {pizza.Dough}");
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

    record Pizza
    {
        public string Dough { get; set; }
        public string[] Ingredients { get; set; }
    }
}
