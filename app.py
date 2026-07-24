from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
import aiosqlite
import os
import json

app = FastAPI()

DB_FILE = "chat.db"

async def init_db():
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                sender TEXT,
                text TEXT,
                time TEXT
            )
        """)
        await db.commit()

@app.on_event("startup")
async def startup_event():
    await init_db()

class ConnectionManager:
    def __init__(self):
        self.active_connections: list[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)
        
        # Отправляем историю сообщений при подключении
        async with aiosqlite.connect(DB_FILE) as db:
            async with db.execute("SELECT sender, text, time FROM messages ORDER BY id ASC") as cursor:
                rows = await cursor.fetchall()
                history = [{"sender": r[0], "text": r[1], "time": r[2]} for r in rows]
                await websocket.send_text(json.dumps(history))

    def disconnect(self, websocket: WebSocket):
        self.active_connections.remove(websocket)

    async def broadcast(self, message: str):
        for connection in self.active_connections:
            await connection.send_text(message)

manager = ConnectionManager()

@app.get("/", response_class=HTMLResponse)
async def get():
    if os.path.exists("index.html"):
        with open("index.html", "r", encoding="utf-8") as f:
            return f.read()
    return "<h1>Файл index.html не найден!</h1>"

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            data = await websocket.receive_text()
            message_data = json.loads(data)
            
            # Сохраняем сообщение в базу
            async with aiosqlite.connect(DB_FILE) as db:
                await db.execute(
                    "INSERT INTO messages (sender, text, time) VALUES (?, ?, ?)",
                    (message_data["sender"], message_data["text"], message_data["time"])
                )
                await db.commit()

            # Рассылаем всем клиентам
            await manager.broadcast(data)
    except WebSocketDisconnect:
        manager.disconnect(websocket)

if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("app:app", host="0.0.0.0", port=port)