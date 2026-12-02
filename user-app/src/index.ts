import { WebSocketServer, WebSocket } from 'ws';
import { ClientMsgSchema } from './validation';
import Redis from 'ioredis';
import { randomUUID } from 'crypto';
import { ServerMsg, Msg, sendRaw, send } from './messages';
import { Channel_prefix, keys } from './confg';

const PORT = Number(process.env.PORT) || 8080;
const wss = new WebSocketServer({ port: PORT, maxPayload: 4 * 1024 });
console.log(`ws server is listening on PORT ${PORT}`);

const REDIS_HOST = process.env.REDIS_HOST || "127.0.0.1";
const REDIS_PORT = Number(process.env.REDIS_PORT) || 6379;
const pub = new Redis({ host: REDIS_HOST, port: REDIS_PORT });
const sub = new Redis({ host: REDIS_HOST, port: REDIS_PORT });
pub.on("error", (e) => console.error(`pub error : ${getErrorMessage(e)}`));
sub.on("error", (e) => console.error(`sub error : ${getErrorMessage(e)}`));

interface Client { id: string, name: string, roomId: string };
const rooms = new Map<string, Set<WebSocket>>();
const clients = new Map<WebSocket, Client>();
const alive = new Set<WebSocket>();

function leaveRoom(ws: WebSocket) {
    const client = clients.get(ws);
    if (!client) return;
    pub.hdel(keys.users(client.roomId), client.id)
        .catch((e) => console.error(`hdel failed : ${getErrorMessage(e)}`));

    const members = rooms.get(client.roomId);
    if (members) {
        members.delete(ws);
        broadCast(client.roomId, Msg.system(`${client.name} left`))
        if (members.size === 0) {
            rooms.delete(client.roomId);
            sub.unsubscribe(keys.channel(client.roomId))
                .catch((e) => console.error(`unsubscribe failed : ${getErrorMessage(e)}`));
        }
    }
    sendUsers(client.roomId);
    clients.delete(ws);
}
function saveChat(roomId: string, msg: ServerMsg) {
    pub.lpush(keys.history(roomId), JSON.stringify(msg))
        .then(() => pub.ltrim(keys.history(roomId), 0, 49))
        .catch((e) => console.error(`savechat failed : ${getErrorMessage(e)}`));
}
function broadCast(roomId: string, msg: ServerMsg) {
    pub.publish(keys.channel(roomId), JSON.stringify(msg))
        .catch((e) => console.error(`publish failed : ${getErrorMessage(e)}`));
}
async function sendUsers(roomId: string) {
    try {
        const users = await pub.hvals(keys.users(roomId));
        broadCast(roomId, Msg.users(users));
    }
    catch (e) {
        console.error(`sendUsers failed : ${getErrorMessage(e)}`);
    }
}
function getErrorMessage(error: unknown): string {
    if (error instanceof Error)
        return error.message;
    return String(error);
}

sub.on("message", (channel, message) => {
    const roomId = channel.slice(Channel_prefix.length);
    const members = rooms.get(roomId);
    if (!members) return;
    for (const c of members) {
        sendRaw(c, message);
    }
});

const LIMIT = 5;
const WINDOW_MS = 3000;
const rate = new Map<WebSocket, { count: number, resetAt: number }>();
function allow(ws: WebSocket): boolean {
    const now = Date.now();
    const r = rate.get(ws);
    if (!r || now >= r.resetAt) {
        rate.set(ws, { count: 1, resetAt: now + WINDOW_MS });
        return true;
    }
    r.count++;
    return r.count <= LIMIT;
}

wss.on('connection', (ws) => {
    console.log(`[${PORT}] new connection`);
    const id = randomUUID();
    ws.on('error', console.error);

    alive.add(ws);
    ws.on("pong", () => alive.add(ws));

    ws.on("message", async (data) => {
        try {

            let raw: unknown;

            try {
                if (!allow(ws)) {
                    send(ws, Msg.error("slow down"));
                    console.log(`slow down`);
                    return;
                }
                raw = JSON.parse(data.toString());
            } catch (e) {
                send(ws, Msg.error("invalid JSON"));
                return;
            }
            const parsed = ClientMsgSchema.safeParse(raw);

            if (!parsed.success) {
                const issue = parsed.error.issues[0];
                const field = issue?.path.join(".") ?? "message";
                send(ws, Msg.error(`${field}: ${issue?.message ?? "invalid"}`));
                return;
            }
            const msg = parsed.data;

            if (msg.type === "join") {
                const { roomId, name } = msg.payload;
                if (clients.get(ws)?.roomId === roomId) return;

                leaveRoom(ws);
                if (!rooms.has(roomId)) {
                    await sub.subscribe(keys.channel(roomId));
                    rooms.set(roomId, new Set())
                }
                rooms.get(roomId)?.add(ws);
                clients.set(ws, { id, name, roomId });
                await pub.hset(keys.users(roomId), id, name)
                await pub.hexpire(keys.users(roomId), 30, "FIELDS", 1, id);

                const past = await pub.lrange(keys.history(roomId), 0, -1);
                for (const message of past.reverse()) {
                    sendRaw(ws, message);
                }
                broadCast(roomId, Msg.system(`${name} joined`));
                sendUsers(roomId);
            }
            if (msg.type === "chat") {
                const client = clients.get(ws);
                if (!client) {
                    send(ws, Msg.error("join a room first"));
                    return;
                };
                broadCast(client.roomId, Msg.chat(client.name, msg.payload.message));
                saveChat(client.roomId, Msg.chat(client.name, msg.payload.message));
            }
        } catch (e) {
            console.error(`message handler failed : ${getErrorMessage(e)}`);
            send(ws, Msg.error("server error"));
        }
    })
    ws.on("close", () => {
        alive.delete(ws);
        rate.delete(ws);
        leaveRoom(ws);
    });
});

const sweeper = setInterval(() => {
    console.log("sweep , clients : ", wss.clients.size, "alive: ", alive.size);
    for (const ws of wss.clients) {
        if (!alive.has(ws)) {
            ws.terminate();
            continue;
        }
        alive.delete(ws);
        ws.ping();
    }
}, 30_000);
const renewer = setInterval(() => {
    for (const c of clients.values()) {
        pub.hexpire(keys.users(c.roomId), 30, "FIELDS", 1, c.id)
            .catch((e) => console.error(`renewer failed : ${getErrorMessage(e)}`));
    }
}, 10_000);
wss.on("close", () => {
    clearInterval(sweeper);
    clearInterval(renewer);
});