import { WebSocket } from "ws";

export type ServerMsg =
    | { type: "chat", payload: { from: string, message: string } }
    | { type: "system", payload: { message: string } }
    | { type: "users", payload: { users: string[] } }
    | { type: "error", payload: { message: string } };

export const Msg = {
    chat: (from: string, message: string): ServerMsg => ({ type: "chat", payload: { from, message } }),
    system: (message: string): ServerMsg => ({ type: "system", payload: { message } }),
    users: (users: string[]): ServerMsg => ({ type: "users", payload: { users } }),
    error: (message: string): ServerMsg => ({ type: "error", payload: { message } })
}
export function sendRaw(ws: WebSocket, msg: string) {
    if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(msg));
}
export function send(ws: WebSocket, msg: ServerMsg) {
    sendRaw(ws, JSON.stringify(msg));
}