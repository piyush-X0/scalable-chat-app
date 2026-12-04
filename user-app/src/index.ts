import { WebSocketServer, WebSocket } from 'ws';
import Redis from 'ioredis';
import { randomUUID } from 'crypto';
import { ClientMsgSchema, firstIssue, getErrorMessage } from './validation';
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
// A room exists on this node from the moment the first local socket asks for it.
// `ready` resolves once the Redis SUBSCRIBE for the room is active, so every
// joiner (first or hundredth) can await the same subscription instead of racing.
interface Room { members: Set<WebSocket>, ready: Promise<void> };
const rooms = new Map<string, Room>();
const clients = new Map<WebSocket, Client>();
const alive = new Set<WebSocket>();

// No `await` between the lookup and `rooms.set`, so in single-threaded JS no other
// join can slip in between them and replace the room (and drop its members).
function getOrCreateRoom(roomId: string): Room {
    const existing = rooms.get(roomId);
    if (existing) return existing;

    const room: Room = { members: new Set(), ready: Promise.resolve() };
    room.ready = sub.subscribe(keys.channel(roomId)).then(
        () => undefined,
        (e) => {
            // failed subscription: forget the room so the next join retries from scratch
            if (rooms.get(roomId) === room) rooms.delete(roomId);
            throw e;
        });
    rooms.set(roomId, room);
    return room;
}

// Remove one socket; when the last one leaves, drop the room and its subscription.
function dropFromRoom(roomId: string, room: Room, ws: WebSocket) {
    room.members.delete(ws);
    if (room.members.size === 0 && rooms.get(roomId) === room) {
        rooms.delete(roomId);
        sub.unsubscribe(keys.channel(roomId))
            .catch((e) => console.error(`unsubscribe failed : ${getErrorMessage(e)}`));
    }
}

function leaveRoom(ws: WebSocket) {
    const client = clients.get(ws);
    if (!client) return;
    removeMember(client.roomId, client.id);

    const room = rooms.get(client.roomId);
    if (room) {
        dropFromRoom(client.roomId, room, ws);
        broadCast(client.roomId, Msg.system(`${client.name} left`))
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
async function addMembers(roomId: string, id: string, name: string) {
    await pub.hset(keys.users(roomId), id, name)
    await pub.hexpire(keys.users(roomId), 30, "FIELDS", 1, id);
}
function renewMember(roomId: string, id: string) {
    pub.hexpire(keys.users(roomId), 30, "FIELDS", 1, id)
        .catch((e) => console.error(`renewer failed : ${getErrorMessage(e)}`));
}
function removeMember(roomId: string, id: string) {
    pub.hdel(keys.users(roomId), id)
        .catch((e) => console.error(`hdel failed : ${getErrorMessage(e)}`));
}

sub.on("message", (channel, message) => {
    const roomId = channel.slice(Channel_prefix.length);
    const room = rooms.get(roomId);
    if (!room) return;
    for (const c of room.members) {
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

            if (!parsed.success)
                return send(ws, Msg.error(firstIssue(parsed.error)));
            const msg = parsed.data;

            if (msg.type === "join") {
                const { roomId, name } = msg.payload;
                if (clients.get(ws)?.roomId === roomId) return;

                leaveRoom(ws);
                const room = getOrCreateRoom(roomId);
                room.members.add(ws);   // same tick as the lookup: the room can't be replaced under us
                try {
                    await room.ready;   // everyone joining this room waits on the same SUBSCRIBE
                } catch (e) {
                    dropFromRoom(roomId, room, ws);
                    throw e;            // handled by the outer catch -> "server error"
                }
                if (ws.readyState !== WebSocket.OPEN) {
                    // socket died while we waited; leaveRoom() couldn't see it yet, so clean up here
                    dropFromRoom(roomId, room, ws);
                    return;
                }
                clients.set(ws, { id, name, roomId });
                await addMembers(roomId, id, name);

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
        renewMember(c.roomId, c.id);
    }
}, 10_000);
wss.on("close", () => {
    clearInterval(sweeper);
    clearInterval(renewer);
});