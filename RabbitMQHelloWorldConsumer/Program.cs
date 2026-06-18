using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
using System.Text.Json;

namespace RabbitMQHelloWorldConsumer
{
    internal class Program
    {
        static int consumerId = 0;
        static async Task Main(string[] args)
        {
            ConnectionFactory factory = new();

            IConnection connection = await factory.CreateConnectionAsync();

            IChannel[] channels = [
                await StartConsume(connection, new()
                {
                    ExchangeName = "events.topic",
                    QueueName = "eu-events.queue",
                    RoutingKey = "*.*.eu",
                }),
                await StartConsume(connection, new()
                {
                    ExchangeName = "events.topic",
                    QueueName = "payment-failed.queue",
                    RoutingKey = "payment.failed.#",
                }),
                await StartConsume(connection, new()
                {
                    ExchangeName = "events.topic",
                    QueueName = "all-orders.queue",
                    RoutingKey = "order.#",
                }),
            ];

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

            await channel.BasicConsumeAsync(parameters.QueueName, false, consumer);

            return channel;
        }

        static async Task<IChannel> CreateChannel(IConnection connection, RabbitMQParameters parameters)
        {
            IChannel channel = await connection.CreateChannelAsync();

            await channel.ExchangeDeclareAsync(parameters.ExchangeName, ExchangeType.Topic);
            await channel.QueueDeclareAsync(parameters.QueueName, false, true, false, null);
            await channel.QueueBindAsync(parameters.QueueName, parameters.ExchangeName, parameters.RoutingKey, null);
            await channel.BasicQosAsync(0, 10, false);

            return channel;
        }

        static async Task<AsyncEventingBasicConsumer> CreateConsumer(IChannel channel, RabbitMQParameters parameters)
        {
            var currentConsumerId = ++consumerId;
            var consumer = new AsyncEventingBasicConsumer(channel);
            consumer.ReceivedAsync += async (ch, ea) =>
            {
                var text = Encoding.UTF8.GetString(ea.Body.Span);
                await Task.Delay(1000);

                Console.WriteLine($"ConsumerId: {currentConsumerId}, Queue Name: {parameters.QueueName}, {text}");
                await channel.BasicAckAsync(ea.DeliveryTag, false);
            };
            return consumer;
        }
    }

    record class RabbitMQParameters
    {
        public string ExchangeName { get; set; }
        public string QueueName { get; set; }
        public string RoutingKey { get; set; }
    }
}
