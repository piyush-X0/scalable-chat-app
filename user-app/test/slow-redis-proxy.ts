// Adds fixed latency between a node and Redis so the join race is reproducible.
// (On localhost the Redis round-trip is ~0.1ms, which hides the race; real networks don't.)
//
// Usage: DELAY_MS=15 npx tsx test/slow-redis-proxy.ts      # listens on :6380 -> redis :6379
//        then start the node with REDIS_PORT=6380
import * as net from 'net';

const LISTEN = Number(process.env.PROXY_PORT ?? 6380);
const TARGET_HOST = process.env.REDIS_HOST ?? '127.0.0.1';
const TARGET_PORT = Number(process.env.REDIS_PORT ?? 6379);
const DELAY = Number(process.env.DELAY_MS ?? 15);

net.createServer((client) => {
    const up = net.connect(TARGET_PORT, TARGET_HOST);
    const pipe = (from: net.Socket, to: net.Socket) =>
        from.on('data', (d) => setTimeout(() => { if (to.writable) to.write(d); }, DELAY));
    pipe(client, up);
    pipe(up, client);
    client.on('close', () => up.destroy());
    up.on('close', () => client.destroy());
    client.on('error', () => {});
    up.on('error', () => {});
}).listen(LISTEN, () => console.log(`slow redis proxy :${LISTEN} -> ${TARGET_HOST}:${TARGET_PORT} (+${DELAY}ms each way)`));
