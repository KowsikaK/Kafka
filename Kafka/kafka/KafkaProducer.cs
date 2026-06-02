using Confluent.Kafka;
using Newtonsoft.Json;

namespace Kafka.kafka
{
    public class KafkaProducer: IKafkaProducer
    {
        private readonly IProducer<string, string> kafkaProducer;

        public KafkaProducer(string bootstrapServers)
        {
            var producerConfig = new ProducerConfig
            {
                BootstrapServers = bootstrapServers,
            };

            this.kafkaProducer = new ProducerBuilder<string, string>(producerConfig).Build(); //Create producer using these settings
        }

        public void SendMessage<T>(string topic, string key, T message)
        {
            var serialized_message = JsonConvert.SerializeObject(message);
            kafkaProducer.Produce(topic, new Message<string, string> { Key = key, Value = serialized_message });
        }

        public void Dispose()
        {
            kafkaProducer?.Dispose();
        }
    }
}
