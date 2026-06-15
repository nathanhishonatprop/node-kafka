const { Kafka } = require('kafkajs');
const pgp = require('pg-promise')();

const db = pgp({
    host: '127.0.0.1',
    port: 5432,
    database: 'your_db',
    user: 'your_user',
    password: 'your_password'
});

// Creates the Kafka client — knows how to reach the broker but doesn't connect yet.
const kafka = new Kafka({
    brokers: ['127.0.0.1:9092'],
    clientId: 'real-estate-consumer'
});

// All consumers sharing the same groupId form a group. Kafka divides partitions
// among them so each message is processed by only one consumer in the group.
// e.g. 4 partitions + 4 pods with this groupId = each pod owns 1 partition.
const consumer = kafka.consumer({
    groupId: 'real-estate-listings-group',
    maxBytesPerPartition: 524288, // 512KB per partition per fetch
    minBytes: 1,
    maxWaitTimeInMs: 1000,
});

// pg-promise precompiles the INSERT structure for each table at startup.
// This lets it build efficient multi-row INSERT queries without re-parsing
// the column list on every batch.
const listingsCS = new pgp.helpers.ColumnSet(
    ['listing_master_id', 'event_type', 'school_rating', 'neighborhood_safety', 'event_timestamp'],
    { table: 'listings' }
);

const outboxCS = new pgp.helpers.ColumnSet(
    ['event_type', 'entity_id', 'payload'],
    { table: 'outbox_events' }
);

const dlqCS = new pgp.helpers.ColumnSet(
    ['topic', 'kafka_partition', 'kafka_offset', 'payload', 'error'],
    { table: 'dead_letter_queue' }
);

//example etl function
function transformListing(rawPayload) {
    return {
        listing_master_id: rawPayload.listingMasterId,
        event_type: rawPayload.eventType || 'NEW',
        school_rating: rawPayload.schoolRating ?? null,
        neighborhood_safety: rawPayload.neighborhoodSafety ?? null,
        event_timestamp: new Date(rawPayload.eventTS || Date.now())
    };
}

async function main() {
    await consumer.connect();

    // fromBeginning: true means start from offset 0 if this group has no committed
    // offset yet. If offsets are already committed, it picks up from where it left off.
    await consumer.subscribe({ topic: 'test-topic', fromBeginning: true });

    console.log('Consumer is live...');

    await consumer.run({
        // eachBatch is called once per batch of messages pulled from Kafka.
        // Using eachBatch instead of eachMessage gives us control over offset
        // commits and lets us do a single bulk DB write per batch.
        eachBatch: async ({ batch, resolveOffset, heartbeat }) => {
            console.log(`Received batch of ${batch.messages.length} messages`);

            // Three buckets — good messages go to listings + outbox, bad ones go to DLQ.
            const goodListings = [];
            const outboxEvents = [];
            const deadLetters = [];

            for (const message of batch.messages) {
                try {
                    const rawPayload = JSON.parse(message.value.toString('utf8'));
                    const listing = transformListing(rawPayload);
                    goodListings.push(listing);

                    // Every successfully processed listing also gets an outbox event.
                    // The poller picks these up and forwards them to OpenSearch.
                    outboxEvents.push({
                        event_type: listing.event_type,
                        entity_id: listing.listing_master_id,
                        payload: JSON.stringify(rawPayload)
                    });
                } catch (err) {
                    // Bad messages (malformed JSON, missing fields) go to the DLQ
                    // instead of throwing — the loop keeps going and the batch isn't blocked.
                    console.error(`Bad record at offset ${message.offset}: ${err.message}`);
                    deadLetters.push({
                        topic: batch.topic,
                        kafka_partition: batch.partition,
                        kafka_offset: parseInt(message.offset, 10),
                        payload: message.value.toString('utf8'),
                        error: err.message
                    });
                }

                // Tell KafkaJS this message is handled. It tracks the highest resolved
                // offset and commits it at the end of the batch.
                resolveOffset(message.offset);

                // Tell Kafka the consumer is still alive. Without this, Kafka may assume
                // the consumer crashed during a long batch and trigger a rebalance.
                await heartbeat();
            }

            // Single transaction at the end of the batch — all listings and their outbox
            // events land together or not at all. If this throws, the offset won't be
            // committed and Kafka will redeliver the batch.
            await db.tx(async t => {
                if (goodListings.length > 0) {
                    await t.none(pgp.helpers.insert(goodListings, listingsCS));
                    await t.none(pgp.helpers.insert(outboxEvents, outboxCS));
                }
                if (deadLetters.length > 0) {
                    await t.none(pgp.helpers.insert(deadLetters, dlqCS));
                }
            });

            console.log(`Saved ${goodListings.length} listings, ${deadLetters.length} to DLQ`);
        }
    });
}

main().catch(err => {
    console.error('Fatal consumer error:', err);
    process.exit(1);
});