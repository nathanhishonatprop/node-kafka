const pgp = require('pg-promise')();

const db = pgp({
    host: '127.0.0.1',
    port: 5432,
    database: 'your_db',
    user: 'your_user',
    password: 'your_password'
});

const POLL_INTERVAL_MS = 2000;

async function mockPushToOpenSearch(event) {
    await new Promise(resolve => setTimeout(resolve, 50));
    console.log(`[OpenSearch] Indexed ${event.event_type} for listing ${event.entity_id}`, event.payload);
}

async function poll() {
    const events = await db.any(
        'SELECT * FROM outbox_events WHERE processed_at IS NULL ORDER BY id ASC LIMIT 100'
    );

    if (events.length === 0) return;

    console.log(`Found ${events.length} unprocessed outbox events`);

    for (const event of events) {
        try {
            await mockPushToOpenSearch(event);
            await db.none('UPDATE outbox_events SET processed_at = NOW() WHERE id = $1', [event.id]);
        } catch (err) {
            // Leave processed_at null — will retry on next poll cycle
            console.error(`Failed to process event ${event.id}: ${err.message}`);
        }
    }
}

async function main() {
    console.log('Outbox poller is live...');
    while (true) {
        await poll().catch(err => console.error('Poll cycle error:', err.message));
        await new Promise(resolve => setTimeout(resolve, POLL_INTERVAL_MS));
    }
}

main().catch(err => {
    console.error('Fatal poller error:', err);
    process.exit(1);
});