using Microsoft.EntityFrameworkCore;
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
            var exchangeName = "payment.exchange";
            var retryExchangeName = "payment.retry.exchange";
            var deadLetteredExchangeName = "payment.dlx";

            var queueName = "payment.process.queue";
            var retryQueueName = "payment.retry.queue";
            var deadLetteredQueueName = "payment.dlq";

            ConnectionFactory factory = new();

            IConnection connection = await factory.CreateConnectionAsync();

            IChannel channel = await CreateChannel(connection, new()
            {
                ExchangeName = exchangeName,
                QueueName = queueName,
                RoutingKey = "",
                Arguments = new()
                {
                    {"x-dead-letter-exchange" , deadLetteredExchangeName },
                },
            });
            IChannel retryChannel = await CreateChannel(connection, new()
            {
                ExchangeName = retryExchangeName,
                QueueName = retryQueueName,
                RoutingKey = "",
                Arguments = new()
                {
                    { "x-message-ttl", 5000 },
                    {"x-dead-letter-exchange" , exchangeName },
                    {"x-dead-letter-routing-key" , "" },
                }
            });
            IChannel deadLetteredChannel = await CreateChannel(connection, new()
            {
                ExchangeName = deadLetteredExchangeName,
                QueueName = deadLetteredQueueName,
                RoutingKey = "",
            });

            AsyncEventingBasicConsumer generalConsumer = new(channel);
            generalConsumer.ReceivedAsync += async (ch, ea) =>
                {
                    try
                    {
                        JsonSerializerOptions options = new()
                        {
                            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
                        };
                        var paymentString = Encoding.UTF8.GetString(ea.Body.Span);
                        var payment = JsonSerializer.Deserialize<PaymentRequested>(paymentString, options);
                        if (payment.Attempt >= 3)
                        {
                            Console.WriteLine($"General: Dead Lettered");

                            await deadLetteredChannel.BasicPublishAsync(deadLetteredExchangeName, "", mandatory: false, body: ea.Body);
                            await channel.BasicAckAsync(ea.DeliveryTag, false);
                        }
                        else if (payment.Amount < 0)
                        {
                            payment.Attempt++;
                            await Publish(retryChannel, payment, retryExchangeName);
                            Console.WriteLine("General: Amount ie less then zero");
                            await channel.BasicAckAsync(ea.DeliveryTag, false);
                        }
                        else
                        {
                            using ApplicationContext db = new();
                            db.Database.EnsureCreated();
                            if (db.PaymentRequesteds.Any(p => p.PaymentId == payment.PaymentId))
                            {
                                Console.WriteLine($"General: Duplicate message skipped {paymentString}");
                            }
                            else
                            {
                                db.Add(payment);
                                await db.SaveChangesAsync();
                                Console.WriteLine($"General: Receiving {paymentString}");
                            }
                            await channel.BasicAckAsync(ea.DeliveryTag, false);
                        }
                    }
                    catch (DbUpdateException)
                    {
                        Console.WriteLine($"General: Duplicate message skipped");
                        await channel.BasicNackAsync(ea.DeliveryTag, false, false);
                    }
                    catch (Exception exc)
                    {
                        Console.WriteLine(exc.Message);
                        await deadLetteredChannel.BasicPublishAsync(deadLetteredExchangeName, "", mandatory: true, body: ea.Body);
                        await channel.BasicNackAsync(ea.DeliveryTag, false, false);
                    }
                };

            await channel.BasicConsumeAsync(queueName, false, generalConsumer);

            AsyncEventingBasicConsumer deadLetteredConsumer = new(deadLetteredChannel);
            deadLetteredConsumer.ReceivedAsync += async (ch, ea) =>
            {
                var paymentString = Encoding.UTF8.GetString(ea.Body.Span);
                Console.WriteLine($"Dead lettered: {paymentString}");
                await deadLetteredChannel.BasicAckAsync(ea.DeliveryTag, false);
            };
            await deadLetteredChannel.BasicConsumeAsync(deadLetteredQueueName, false, deadLetteredConsumer);

            Console.ReadLine();

            await connection.CloseAsync();
            await connection.DisposeAsync();
        }

        static async Task Publish(IChannel channel, PaymentRequested payment, string exchangeName)
        {
            JsonSerializerOptions options = new()
            {
                PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            };

            var props = new BasicProperties
            {
                ContentType = "application/json",
                DeliveryMode = DeliveryModes.Persistent,
            };
            var paymentJson = JsonSerializer.Serialize(payment, options);
            var paymentBytes = Encoding.UTF8.GetBytes(paymentJson);

            await channel.BasicPublishAsync(exchangeName, "", mandatory: true, basicProperties: props, body: paymentBytes);
        }

        static async Task<IChannel> CreateChannel(IConnection connection, RabbitMQParameters parameters)
        {
            IChannel channel = await connection.CreateChannelAsync();

            await channel.ExchangeDeclareAsync(exchange: parameters.ExchangeName, type: ExchangeType.Direct, durable: true);
            await channel.QueueDeclareAsync(parameters.QueueName, durable: true, exclusive: false, autoDelete: false, arguments: parameters.Arguments);
            await channel.QueueBindAsync(queue: parameters.QueueName, exchange: parameters.ExchangeName, routingKey: parameters.RoutingKey, arguments: null);
            await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 10, global: false);

            return channel;
        }
    }

    record class RabbitMQParameters
    {
        public string ExchangeName { get; set; }
        public string QueueName { get; set; }
        public string RoutingKey { get; set; }
        public Dictionary<string, object> Arguments { get; set; }
    }
}
