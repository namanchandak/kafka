process.env.KAFKAJS_NO_PARTITIONER_WARNING = '1';
const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'wikimedia-consumer',
  brokers: ['localhost:9092']
});

const consumer = kafka.consumer({ groupId: 'wikimedia-group' });

const run = async () => {
  await consumer.connect();
  console.log("Consumer connected. Listening for Wikimedia changes...");

  // Subscribe to the topic. 
  // fromBeginning: true ensures you see the data your producer sent earlier.
  await consumer.subscribe({ topic: 'wikimedia', fromBeginning: true });

  await consumer.run({

    // autoCommit: false,
    eachMessage: async ({ topic, partition, message }) => {
      try {
        const rawValue = message.value.toString();
        const json = JSON.parse(rawValue);

        // Displaying interesting fields from the Wikipedia edit
        console.log(`
--- New Edit Detected ---
User: ${json.user}
Page: ${json.title}
Comment: ${json.comment || 'No comment'}
URL: ${json.meta.uri}
Partition: ${partition} | Offset: ${message.offset}
        `);

      //   await consumer.commitOffsets([
      //   {
      //     topic,
      //     partition,
      //     // We commit (current offset + 1) to tell Kafka where to START next time
      //     offset: (BigInt(message.offset) + 1n).toString()
      //   }
      // ]);

      } catch (err) {
        console.log("Received a non-JSON heartbeat or message.");
      }
    },
  });
};

run().catch(console.error);