const { Kafka, Partitioners } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'my-app',
  brokers: ['localhost:9092'],
  retry: {
    initialRetryTime: 100,
    retries: 8 // Give it more chances to find the topic
  }
});

// Fix the warning by using the LegacyPartitioner
const producer = kafka.producer({ createPartitioner: Partitioners.LegacyPartitioner });
const consumer = kafka.consumer({ groupId: 'test-group' });

const run = async () => {
  await producer.connect();
  await consumer.connect();
  console.log("Connected to Kafka!");

  await consumer.subscribe({ topic: 'my-new-topic', fromBeginning: true });

  // Start consumer
  consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      console.log(`[Received]: ${message.value.toString()} from Partition ${partition}`);
    },
  });

  // WAIT a moment for metadata to sync
  console.log("Waiting for metadata sync...");
  await new Promise(resolve => setTimeout(resolve, 2000));

  console.log("Sending test message...");
  await producer.send({
    topic: 'my-new-topic',
    messages: [{ value: 'Testing metadata stability1!' }],
  });
};

run().catch(console.error);