const { Kafka } = require('kafkajs');

const kafka = new Kafka({
    brokers: ['127.0.0.1:9092'],
    clientId: 'real-estate-producer'
});

const producer = kafka.producer();

function generateMockId() {
    const chars = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';
    let result = 'Q008';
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
    const TOTAL_MESSAGES = 100;
    const messagesToSend = [];

    console.log(`Generating ${TOTAL_MESSAGES} fake real estate listings...`);

    for (let i = 0; i < TOTAL_MESSAGES; i++) {
        const payload = {
            listingMasterId: generateMockId(),
            eventType: Math.random() > 0.2 ? 'NEW' : 'UPDATE',
            schoolRating: Math.floor(Math.random() * 4) + 6,       // 6–10
            neighborhoodSafety: Math.random() > 0.3 ? 'High' : 'Medium',
            eventTS: new Date().toISOString().replace('T', ' ').substring(0, 23)
        };

        messagesToSend.push({ value: JSON.stringify(payload) });
    }

    console.log(`Sending batch of ${TOTAL_MESSAGES} payloads to topic "${topic}"...`);

    await producer.send({ topic, messages: messagesToSend });

    console.log('Successfully published all events to the broker.');
}

run()
    .catch(err => console.error('Producer error:', err))
    .finally(async () => {
        await producer.disconnect();
        process.exit(0);
    });