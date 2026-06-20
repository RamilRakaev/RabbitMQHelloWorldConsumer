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

            await channel.ExchangeDeclareAsync(exchange: parameters.ExchangeName, type: ExchangeType.Topic);
            await channel.QueueDeclareAsync(parameters.QueueName, durable: true, exclusive: false, autoDelete: false, arguments: null);
            await channel.QueueBindAsync(queue: parameters.QueueName, exchange: parameters.ExchangeName, routingKey: parameters.RoutingKey, arguments: null);
            await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 10, global: false);

            return channel;
        }

        static async Task<AsyncEventingBasicConsumer> CreateConsumer(IChannel channel, RabbitMQParameters parameters)
        {
            var currentConsumerId = ++consumerId;
            var consumer = new AsyncEventingBasicConsumer(channel);
            consumer.ReceivedAsync += async (ch, ea) =>
            {
                await Task.Delay(1000);
                try
                {
                    JsonSerializerOptions options = new()
                    {
                        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
                    };
                    var order = JsonSerializer.Deserialize<Order>(ea.Body.Span, options);
                    if (order is null || order.Amount < 0)
                    {
                        Console.WriteLine($"ConsumerId: {currentConsumerId}, Queue Name: {parameters.QueueName}, Amount is less than zero");
                        await channel.BasicNackAsync(ea.DeliveryTag, false, false);
                    }
                    else
                    {
                        Console.WriteLine($"ConsumerId: {currentConsumerId}, Queue Name: {parameters.QueueName}, {order}");
                        await channel.BasicAckAsync(ea.DeliveryTag, false);
                    }
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"ConsumerId: {currentConsumerId}, Queue Name: {parameters.QueueName}, Error");
                    await channel.BasicNackAsync(ea.DeliveryTag, false, false);
                }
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

    record Order(string OrderId, decimal Amount, string Currency);
}
