const { KafkaJS } = require('@confluentinc/kafka-javascript');
const pgp = require('pg-promise')(); // Removed axios completely

// 1. Database Connection
const db = pgp({
    host: '127.0.0.1',
    port: 5432,
    database: 'your_db',
    user: 'your_user',
    password: 'your_password'
});

// 2. Initialize the Confluent Client
const kafka = new KafkaJS.Kafka({
    kafkaJS: {
        brokers: ['127.0.0.1:9092'], // Changed from 'localhost:9092'
        clientId: 'real-estate-consumer'
    }
});

const consumer = kafka.consumer({
    // 📍 Corrected root-level parameters for @confluentinc/kafka-javascript
    kafkaJS: {
        groupId: 'real-estate-listings-group',
        fromBeginning: true
    }
});


// 3. Compiled ColumnSets matched precisely to your init.sql structure
const listingsCS = new pgp.helpers.ColumnSet(
    ['listing_master_id', 'event_type', 'school_rating', 'neighborhood_safety', 'event_timestamp'],
    { table: 'listings' }
);

const metaCS = new pgp.helpers.ColumnSet(
    ['kafka_offset', 'kafka_partition', 'kafka_topic'],
    { table: 'kafka_offsets_processed' }
);

// Step 1: Simulated HTTP Request (No actual network calls)
async function fetchNeighborhoodDataFake(listingMasterId) {
    // Simulate a 100ms API response latency using a Promise
    await new Promise(resolve => setTimeout(resolve, 100));

    // Return completely fake, local mock metrics
    return {
        schoolRating: Math.floor(Math.random() * 4) + 6,
        safetyIndex: 'High'
    };
}

// Step 2: ETL Transformation
function transformListing(rawPayload, neighborhood) {
    return {
        listing_master_id: rawPayload.listingMasterId,
        event_type: rawPayload.eventType || 'NEW',
        school_rating: neighborhood.schoolRating,
        neighborhood_safety: neighborhood.safetyIndex,
        event_timestamp: new Date(rawPayload.eventTS || Date.now())
    };
}

function transformMeta(message, topic, partition) {
    return {
        kafka_offset: parseInt(message.offset, 10),
        kafka_partition: partition,
        kafka_topic: topic
    };
}

async function main() {
    console.log('Connecting to local Kafka broker...');
    await consumer.connect();

    console.log('Subscribing to "test-topic"...');
    await consumer.subscribe({ topic: 'test-topic' });

    console.log('🚀 Offline Consumer is live and listening for batches...');

    await consumer.run({
        eachBatch: async ({ batch, resolveOffset, heartbeat, commitOffsetsIfNecessary }) => {
            console.log(`\n📦 Received a batch of ${batch.messages.length} listings from Kafka.`);

            const cleanListingsBatch = [];
            const metaBatch = [];
            const HTTP_CHUNK_SIZE = 10;

            // Loop through the messages in concurrent chunks of 10
            for (let i = 0; i < batch.messages.length; i += HTTP_CHUNK_SIZE) {
                const currentChunk = batch.messages.slice(i, i + HTTP_CHUNK_SIZE);

                const chunkPromises = currentChunk.map(async (message) => {
                    try {
                        const rawPayload = JSON.parse(message.value.toString('utf8'));

                        // Call our simulated fake HTTP function
                        const neighborhood = await fetchNeighborhoodDataFake(rawPayload.listingMasterId);

                        const listing = transformListing(rawPayload, neighborhood);
                        const meta = transformMeta(message, batch.topic, batch.partition);

                        return { listing, meta, offset: message.offset };
                    } catch (err) {
                        console.error(`❌ Skipped bad record at offset ${message.offset}:`, err.message);
                        return null;
                    }
                });

                const chunkResults = (await Promise.all(chunkPromises)).filter(Boolean);

                for (const res of chunkResults) {
                    cleanListingsBatch.push(res.listing);
                    metaBatch.push(res.meta);
                    resolveOffset(res.offset);
                }

                await heartbeat();
            }

            // Perform single transaction batch insert to Postgres
            if (cleanListingsBatch.length > 0) {
                try {
                    await db.tx(async t => {
                        const listingsQuery = pgp.helpers.insert(cleanListingsBatch, listingsCS);
                        console.log('\n--- 🚀 GENERATED POSTGRES MULTI-ROW INSERT QUERY ---');
                        console.log(listingsQuery);
                        console.log('---------------------------------------------------\n');

                        await t.none(listingsQuery);

                        const metaQuery = pgp.helpers.insert(metaBatch, metaCS);
                        await t.none(metaQuery);
                    });
                    console.log(`💾 Saved all ${cleanListingsBatch.length} items to Postgres in one database query.`);
                } catch (dbErr) {
                    console.error('💥 DB Transaction failed, rolling back whole batch:', dbErr.message);
                    throw dbErr;
                }
            }

            await commitOffsetsIfNecessary();
        }
    });
}

main().catch((err) => {
    console.error('Fatal consumer error:', err);
    process.exit(1);
});
