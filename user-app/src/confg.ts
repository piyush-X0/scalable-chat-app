

export const keys = {
    channel: (roomId: string) => `room:${roomId}`,
    users: (roomId: string) => `users${roomId}`,
    history: (roomId: string) => `history:${roomId}`
}
export const Channel_prefix = `room:`; 
