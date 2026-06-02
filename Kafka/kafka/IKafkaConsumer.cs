namespace Kafka.kafka
{
    public interface IKafkaConsumer
    {
        public void StartConsuming(string topic);
    }
}
