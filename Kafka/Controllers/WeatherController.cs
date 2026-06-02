using Confluent.Kafka;
using Microsoft.AspNetCore.Mvc;

namespace Kafka.Controllers
{
    [ApiController]
    [Route("api/[controller]")]
    public class WeatherController : ControllerBase
    {
        private readonly string bootstrapServers = "localhost:29092";
        private readonly string topicName = "weather-topic";

        [HttpPost("publish")]
        public async Task<IActionResult> Publish()
        {
            var config = new ProducerConfig
            {
                BootstrapServers = bootstrapServers
            };

            using var producer = new ProducerBuilder<Null, string>(config).Build();

            string weatherData = "Today's weather is sunny";

            await producer.ProduceAsync(topicName, new Message<Null, string>
            {
                Value = weatherData
            });

            return Ok($"Published: {weatherData}");
        }

        [HttpGet("consume")]
        public IActionResult Consume()
        {
            var config = new ConsumerConfig
            {
                BootstrapServers = "localhost:29092",
                GroupId = "weather-group",
                AutoOffsetReset = AutoOffsetReset.Earliest
            };

            using var consumer = new ConsumerBuilder<Ignore, string>(config).Build(); // create consumer

            consumer.Subscribe(topicName); //subscribe topic

            var result = consumer.Consume(TimeSpan.FromSeconds(5)); // read kafka msg

            if (result == null)
                return NotFound("No data found");

            return Ok(result.Message.Value); //return data
        }
    }
}
