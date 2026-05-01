const { Kafka } = require('kafkajs');
const { Client } = require('@opensearch-project/opensearch');

// 1. Initialize OpenSearch Client
const osClient = new Client({
    node: 'http://localhost:9200',
});

// 2. Initialize Kafka
const kafka = new Kafka({
    clientId: 'opensearch-consumer',
    brokers: ['localhost:9092']
});

const consumer = kafka.consumer({ groupId: 'wikimedia-os-group' });

const run = async () => {
    await consumer.connect();
    await consumer.subscribe({ topic: 'wikimedia', fromBeginning: true });

    console.log("🚀 Consumer started. Polling Kafka and pushing to OpenSearch...");

    await consumer.run({
        // Using eachBatch instead of eachMessage for much better performance
        eachBatch: async ({ batch, resolveOffset, heartbeat }) => {
            const operations = [];

            for (let message of batch.messages) {
                try {
                    const rawData = JSON.parse(message.value.toString());
                    
                    // Wikimedia provides a unique ID, otherwise use Kafka coordinates
                    const docId = rawData.id || `${batch.partition}-${message.offset}`;
                    const uniqueId = rawData.meta.id;

                    console.log(`Processing Message ID: ${docId}`);

                    // OpenSearch Bulk Format: [Action, Document, Action, Document...]
                    operations.push({ index: { _index: 'wikimedia_edits', _id: uniqueId } });
                    operations.push({
                        id: rawData.meta.id,
                        user: rawData.user,
                        title: rawData.title,
                        comment: rawData.comment,
                        server_name: rawData.server_name,
                        timestamp: rawData.meta ? rawData.meta.dt : new Date().toISOString(),
                    });

                    resolveOffset(message.offset);
                } catch (e) {
                    console.error("Skipping malformed message");
                }
            }

            if (operations.length > 0) {
                const { body: bulkResponse } = await osClient.bulk({ refresh: true, body: operations });
                
                if (bulkResponse.errors) {
                    console.error("Some documents failed to index");
                } else {
                    console.log(`Successfully indexed batch of ${batch.messages.length} messages.`);
                }
            }

            // Tell Kafka we are still alive
            await heartbeat();
        },
    });
};

run().catch(console.error);