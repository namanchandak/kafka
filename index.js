process.env.KAFKAJS_NO_PARTITIONER_WARNING = '1'; // Silences the warning
const { Kafka, Partitioners } = require('kafkajs');
const { EventSource } = require('eventsource'); // Changed this line

const kafka = new Kafka({
  clientId: 'wikimedia-producer',
  brokers: ['localhost:9092']
});

const producer = kafka.producer({ createPartitioner: Partitioners.LegacyPartitioner });
const url = 'https://stream.wikimedia.org/v2/stream/mediawiki.recentchange';

const run = async () => {
  await producer.connect();
  console.log("Connected to Kafka. Starting Wikimedia stream...");

  const eventSource = new EventSource(url);

  eventSource.onmessage = async (event) => {
    try {
      // Wikimedia events can be large, so we just log a tiny bit of info
      const data = JSON.parse(event.data);
      
      await producer.send({
        topic: 'wikimedia',
        messages: [{ value: event.data }],
      });
      
      console.log(`[Sent] Edit by ${data.user} on ${data.server_name}`);
    } catch (err) {
      // Sometimes heartbeat events aren't valid JSON, we can skip those
    }
  };

  eventSource.onerror = (error) => {
    console.error("EventSource failed:", error);
  };

  // Stop after 40 seconds
  setTimeout(async () => {
    console.log("40 seconds up! Shutting down...");
    eventSource.close();
    await producer.disconnect();
    process.exit(0);
  }, 40000);
};

run().catch(console.error);