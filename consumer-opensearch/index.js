const { Client } = require('@opensearch-project/opensearch');

// Initialize the client
// Since security is disabled in your docker-compose, we use http
const client = new Client({
  node: 'http://localhost:9200',
});

const indexName = 'wikimedia_edits';

async function createIndex() {
  try {
    // 1. Check if index already exists
    const exists = await client.indices.exists({ index: indexName });

    if (exists.body) {
      console.log(`Index "${indexName}" already exists.`);
      return;
    }

    // 2. Create the index with optional mappings
    console.log(`Creating index: ${indexName}...`);
    await client.indices.create({
      index: indexName,
      body: {
        settings: {
          index: {
            number_of_shards: 1,
            number_of_replicas: 0, // Set to 0 for single-node dev
          },
        },
        mappings: {
          properties: {
            user: { type: 'keyword' },
            title: { type: 'text' },
            comment: { type: 'text' },
            timestamp: { type: 'date' },
            server_name: { type: 'keyword' }
          },
        },
      },
    });

    console.log(`Successfully created index: ${indexName}`);
  } catch (error) {
    console.error('Error creating OpenSearch index:', error);
  } finally {
    // Optional: close connection if this is a standalone script
    // process.exit(); 
  }
}

createIndex();