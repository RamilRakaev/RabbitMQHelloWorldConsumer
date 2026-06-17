using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text.Json;

namespace RabbitMQHelloWorldConsumer
{
    internal class Program
    {
        static int consumerId = 0;
        static async Task Main(string[] args)
        {
            RabbitMQParameters rabbitMQParameters = new()
            {
                exchangeName = "FuckingExchange",
                queueName = "FuckingQueue",
                routingKey = "FuckingExchangeWithFuckingQueue",
            };

            ConnectionFactory factory = new()
            {
                UserName = "guest",
                Password = "guest",
                HostName = "localhost",
                Port = 5672,
            };

            IConnection connection = await factory.CreateConnectionAsync();

            IChannel[] channels = [await StartConsume(connection, rabbitMQParameters),
                await StartConsume(connection, rabbitMQParameters),
                await StartConsume(connection, rabbitMQParameters)];

            Console.ReadLine();

            foreach (var channel in channels)
            {
                await channel.CloseAsync();
                await channel.DisposeAsync();
            }

            await connection.CloseAsync();
            await connection.DisposeAsync();
        }

        static async Task<IChannel> StartConsume(IConnection connection, RabbitMQParameters parameters)
        {
            var channel = await CreateChannel(connection, parameters);
            var consumer = await CreateConsumer(channel, parameters);

            await channel.BasicConsumeAsync(parameters.queueName, false, consumer);

            return channel;
        }

        static async Task<IChannel> CreateChannel(IConnection connection, RabbitMQParameters parameters)
        {
            IChannel channel = await connection.CreateChannelAsync();

            await channel.ExchangeDeclareAsync(parameters.exchangeName, ExchangeType.Direct);
            await channel.QueueDeclareAsync(parameters.queueName, false, false, false, null);
            await channel.QueueBindAsync(parameters.queueName, parameters.exchangeName, parameters.routingKey, null);
            await channel.BasicQosAsync(0, 10, false);

            return channel;
        }

        static async Task<AsyncEventingBasicConsumer> CreateConsumer(IChannel channel, RabbitMQParameters parameters)
        {
            var currentConsumerId = ++consumerId;
            var consumer = new AsyncEventingBasicConsumer(channel);
            consumer.ReceivedAsync += async (ch, ea) =>
            {
                var task = JsonSerializer.Deserialize<Work>(ea.Body.Span);

                await Task.Delay(1000);

                Console.WriteLine($"ConsumerId: {currentConsumerId}, TaskId: {task.TaskId}, Type: {task.Type}, Payload: {task.Payload}");
                await channel.BasicAckAsync(ea.DeliveryTag, false);
            };
            return consumer;
        }
    }

    record class RabbitMQParameters
    {
        public string exchangeName { get; set; }
        public string queueName { get; set; }
        public string routingKey { get; set; }
    }


    record Work
    {
        public Guid TaskId { get; set; }
        public string Type { get; set; }
        public string Payload { get; set; }
    }
}
