const { KafkaJS } = require('@confluentinc/kafka-javascript');

// 1. Initialize the Confluent Client
const kafka = new KafkaJS.Kafka({
    kafkaJS: {
        brokers: ['127.0.0.1:9092'], // Changed from 'localhost:9092'
        clientId: 'real-estate-consumer'
    }
});

const producer = kafka.producer();

// Helper to generate a random alphanumeric ID matching your payload format
function generateMockId() {
    const chars = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';
    let result = 'Q008'; // Start with a recognizable corporate prefix
    for (let i = 0; i < 36; i++) {
        result += chars.charAt(Math.floor(Math.random() * chars.length));
    }
    return result;
}

async function run() {
    console.log('Connecting to local Kafka broker as producer...');
    await producer.connect();
    console.log('Successfully connected.');

    const topic = 'test-topic';
    const messagesToSend = [];
    const TOTAL_MESSAGES = 100;

    console.log(`Generating ${TOTAL_MESSAGES} fake real estate listings...`);

    for (let i = 0; i < TOTAL_MESSAGES; i++) {
        // Build payload matching your precise structural design
        const payload = {
            eventType: Math.random() > 0.2 ? 'NEW' : 'UPDATE', // 80% NEW, 20% UPDATE
            listingMasterId: generateMockId(),
            entityType: 'property',
            eventTS: new Date().toISOString().replace('T', ' ').substring(0, 23) // Format: YYYY-MM-DD HH:MM:SS.mmm
        };

        messagesToSend.push({
            value: JSON.stringify(payload)
        });
    }

    console.log(`🚀 Sending batch of ${TOTAL_MESSAGES} payloads to topic "${topic}"...`);

    // Broadcast the full message array to Kafka
    await producer.send({
        topic: topic,
        messages: messagesToSend
    });

    console.log('✅ Successfully published all events to the broker.');
}

run()
    .catch((err) => console.error('Producer runtime error:', err))
    .finally(async () => {
        await producer.disconnect();
        console.log('Disconnected producer client.');
        process.exit(0);
    });
