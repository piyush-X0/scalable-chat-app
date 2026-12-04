// Regression test for the join race (Fix 1).
// N sockets join the SAME brand-new room in the same tick, then one sends a chat message.
// Every socket must receive it. On the buggy code, concurrent joins overwrite each
// other's member Set, so most sockets silently stop receiving messages.
//
// Usage:  WS_URL=ws://localhost:8000 N=30 npx tsx test/join-race.ts
import { WebSocket } from 'ws';

const URL = process.env.WS_URL ?? 'ws://localhost:8000';
const N = Number(process.env.N ?? 30);
const ROOM = `race-${Date.now()}`;
const PING = `ping-${Date.now()}`;

// The server currently double-encodes JSON (Fix 3), so decode until we get an object.
function decode(data: unknown): any {
    let v: unknown = String(data);
    try { while (typeof v === 'string') v = JSON.parse(v); } catch { return null; }
    return v;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function main() {
    const got = new Array<boolean>(N).fill(false);
    const sockets = Array.from({ length: N }, () => new WebSocket(URL));

    sockets.forEach((ws, i) => {
        ws.on('message', (d) => {
            const m = decode(d);
            if (m?.type === 'chat' && m.payload?.message === PING) got[i] = true;
        });
    });

    await Promise.all(sockets.map((ws) => new Promise<void>((res, rej) => {
        ws.once('open', () => res());
        ws.once('error', rej);
    })));

    // Fire every join synchronously so they hit the server in the same burst.
    sockets.forEach((ws, i) =>
        ws.send(JSON.stringify({ type: 'join', payload: { name: `u${i}`, roomId: ROOM } })));

    await sleep(1500);                       // let joins + subscriptions settle
    sockets[0]!.send(JSON.stringify({ type: 'chat', payload: { message: PING } }));
    await sleep(1500);                       // let the broadcast arrive

    const received = got.filter(Boolean).length;
    sockets.forEach((ws) => ws.close());

    if (received === N) {
        console.log(`PASS  ${received}/${N} sockets received the broadcast`);
        process.exit(0);
    }
    console.log(`FAIL  only ${received}/${N} sockets received the broadcast`);
    process.exit(1);
}
main().catch((e) => { console.error(e); process.exit(1); });
