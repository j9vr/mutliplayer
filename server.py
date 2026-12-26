"""Dead Zone's private room-code relay. A host simulates each game; this service
authenticates room membership and forwards bounded game packets over WebSocket.
No accounts, database, or player IP addresses are exposed to game clients.
Run: python server.py (uses PORT or 8080). Put behind HTTPS/WSS in production.
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import secrets
import struct
import time
from collections import deque
from dataclasses import dataclass, field
from aiohttp import web

ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
MAX_ROOMS = int(os.getenv("MAX_ROOMS", "64"))
MAX_CONNECTIONS = MAX_ROOMS * 4 + 32
MAX_PACKET = 96_000
MAX_WAIT = 20 * 60
MAX_GAME = 2 * 60 * 60
ACTIONS = {"reload", *(f"weapon{i}" for i in range(4)), *(f"buyweapon{i}" for i in range(4)), "buyammo", "buymed", "buyarmor", "buydamage"}
SOUNDS = {"pistol", "smg", "shotgun", "rifle", "hurt", "wave", "zombie", "reload", "pickup"}

@dataclass(eq=False)
class Player:
    ws: web.WebSocketResponse
    id: int = 0
    room: Room | None = None
    control: deque = field(default_factory=deque)
    latest_frame: bytes | None = None
    latest_inputs: dict[int, bytes] = field(default_factory=dict)
    ready: asyncio.Event = field(default_factory=asyncio.Event)
    last_rate: float = field(default_factory=time.monotonic)
    count: int = 0
    byte_count: int = 0
    closed: bool = False

    def enqueue(self, data: str | bytes, *, frame=False, input_id=None):
        if self.closed:
            return
        if frame:
            self.latest_frame = data
        elif input_id is not None:
            self.latest_inputs[input_id] = data
        elif len(self.control) < 128:
            self.control.append(data)
        else:
            self.closed = True
            asyncio.create_task(self.ws.close(code=1013, message=b"overloaded"))
        self.ready.set()

    def text(self, **data):
        self.enqueue(json.dumps(data, separators=(",", ":")))

    async def writer(self):
        while not self.ws.closed and not self.closed:
            await self.ready.wait()
            self.ready.clear()
            while self.control:
                data = self.control.popleft()
                await self.send(data)
            if self.latest_inputs:
                batch = self.latest_inputs
                self.latest_inputs = {}
                for data in batch.values():
                    await self.send(data)
            if self.latest_frame is not None:
                data, self.latest_frame = self.latest_frame, None
                await self.send(data)

    async def send(self, data):
        if isinstance(data, str):
            await asyncio.wait_for(self.ws.send_str(data), 2)
        else:
            await asyncio.wait_for(self.ws.send_bytes(data), 2)

    def allowed(self, size):
        now = time.monotonic()
        if now - self.last_rate >= 1:
            self.last_rate = now
            self.count = self.byte_count = 0
        self.count += 1
        self.byte_count += size
        return self.count <= 150 and self.byte_count <= 2_000_000

@dataclass(eq=False)
class Room:
    code: str
    mode: int
    players: dict[int, Player] = field(default_factory=dict)
    started: bool = False
    round: int = 0
    created: float = field(default_factory=time.monotonic)
    started_at: float = 0.0

    def sync(self):
        for p in list(self.players.values()):
            p.text(op="room", code=self.code, id=p.id, ids=list(self.players), mode=self.mode, started=self.started)

    def broadcast_text(self, exclude=0, **data):
        for pid, p in list(self.players.items()):
            if pid != exclude:
                p.text(**data)

    def broadcast_frame(self, data):
        for pid, p in list(self.players.items()):
            if pid != 1:
                p.enqueue(data, frame=True)

rooms: dict[str, Room] = {}
connections: set[Player] = set()

def normalize_code(code):
    return str(code).upper().replace("-", "").replace(" ", "")

def make_code():
    while True:
        code = "".join(secrets.choice(ALPHABET) for _ in range(8))
        if code not in rooms:
            return code

async def close_room(room, reason):
    rooms.pop(room.code, None)
    players = list(room.players.values())
    room.players.clear()
    for p in players:
        p.room = None
        if not p.ws.closed:
            # Control message is best effort; close reason also reaches clients.
            p.text(op="error", message=reason)
            await p.ws.close(code=1001, message=reason.encode()[:100])

async def detach(p):
    room = p.room
    p.room = None
    if room is None:
        return
    room.players.pop(p.id, None)
    if 1 in room.players:
        room.players[1].latest_inputs.pop(p.id, None)
    if p.id == 1:
        await close_room(room, "Host left the room.")
    else:
        room.sync()

def process_control(p, data):
    if not isinstance(data, dict):
        return
    op = data.get("op")
    if p.room is None:
        if op == "create":
            if len(rooms) >= MAX_ROOMS:
                p.text(op="error", message="Relay is full. Try again later.")
                return
            mode = data.get("mode", 0)
            if type(mode) is not int or not 0 <= mode < 3:
                p.text(op="error", message="Invalid game mode.")
                return
            room = Room(make_code(), mode)
            rooms[room.code] = room
            p.id = 1
            p.room = room
            room.players[1] = p
            room.sync()
        elif op == "join":
            code = normalize_code(data.get("code", ""))
            room = rooms.get(code) if re.fullmatch("[A-Z2-9]{8}", code) else None
            if room is None:
                p.text(op="error", message="Room code not found.")
                return
            if room.started:
                p.text(op="error", message="This match has already started.")
                return
            if len(room.players) >= 4:
                p.text(op="error", message="Room is full.")
                return
            p.id = next(i for i in range(2, 5) if i not in room.players)
            p.room = room
            room.players[p.id] = p
            room.sync()
        return
    room = p.room
    if p.id != 1:
        return
    if op == "mode" and not room.started:
        mode = data.get("mode")
        if type(mode) is int and 0 <= mode <= 2:
            room.mode = mode
            room.sync()
    elif op == "start":
        mode = data.get("mode")
        round_no = data.get("round")
        if type(mode) is int and 0 <= mode < 3 and type(round_no) is int and room.round < round_no < 1_000_000 and len(room.players)>=2:
            room.mode = mode
            room.round = round_no
            if not room.started:
                room.started_at = time.monotonic()
            room.started = True
            # Reliable control precedes the first frame in every receiver's queue.
            room.broadcast_text(exclude=1, op="start", mode=mode, round=round_no)
            room.sync()
    elif op == "sound" and room.started and data.get("name") in SOUNDS:
        db = data.get("db", -7)
        if type(db) in (int, float) and -30 <= db <= 0:
            room.broadcast_text(exclude=1, op="sound", name=data["name"], db=float(db))

def process_binary(p, data):
    room = p.room
    if room is None or not room.started or not data:
        return
    kind = data[0]
    if p.id == 1:
        # Frame header: kind, round, sequence, uncompressed size, compressed state.
        if kind != 3 or len(data) < 14 or len(data) > MAX_PACKET:
            return
        round_no, seq, size = struct.unpack_from("<III", data, 1)
        if round_no == room.round and 0 < seq < 2**31 and 0 < size <= 500_000:
            room.broadcast_frame(data)
    else:
        host = room.players.get(1)
        if host is None:
            return
        if kind == 1 and len(data) == 18:
            # Bind sender to the server-side membership, not any client field.
            host.enqueue(bytes((1, p.id)) + data[1:], input_id=p.id)
        elif kind == 2 and 2 <= len(data) <= 32:
            try:
                a = data[1:].decode("ascii")
            except UnicodeDecodeError:
                return
            if a in ACTIONS:
                host.enqueue(bytes((2, p.id)) + data[1:])

async def ws_handler(request):
    if len(connections) >= MAX_CONNECTIONS:
        return web.Response(status=503, text="Relay full")
    ws = web.WebSocketResponse(max_msg_size=MAX_PACKET, heartbeat=20, compress=False)
    await ws.prepare(request)
    p = Player(ws)
    connections.add(p)
    writer = asyncio.create_task(p.writer())
    def writer_done(task):
        if not task.cancelled() and task.exception():
            asyncio.create_task(ws.close(code=1013, message=b"Connection too slow"))
    writer.add_done_callback(writer_done)
    try:
        while not ws.closed:
            # Unjoined sockets cannot occupy a slot indefinitely.
            msg = await ws.receive(timeout=30 if p.room is None else None)
            if msg.type == web.WSMsgType.TEXT:
                if not p.allowed(len(msg.data)) or len(msg.data) > 1024:
                    await ws.close(code=1008, message=b"Rate limit")
                    break
                try:
                    process_control(p, json.loads(msg.data))
                except (ValueError, TypeError, KeyError):
                    pass
            elif msg.type == web.WSMsgType.BINARY:
                if not p.allowed(len(msg.data)):
                    await ws.close(code=1008, message=b"Rate limit")
                    break
                process_binary(p, msg.data)
            elif msg.type in (web.WSMsgType.CLOSE, web.WSMsgType.CLOSING, web.WSMsgType.CLOSED, web.WSMsgType.ERROR):
                break
    except (asyncio.TimeoutError, ConnectionError):
        pass
    finally:
        p.closed = True
        connections.discard(p)
        writer.cancel()
        await asyncio.gather(writer, return_exceptions=True)
        await detach(p)
        await ws.close()
    return ws

async def health(request):
    return web.json_response({"status": "ok", "protocol": 1})

async def cleanup_loop(app):
    async def run():
        while True:
            await asyncio.sleep(15)
            now = time.monotonic()
            for room in list(rooms.values()):
                age = now - (room.started_at if room.started else room.created)
                if age > (MAX_GAME if room.started else MAX_WAIT):
                    await close_room(room, "Room expired. Create a new one.")
    task = asyncio.create_task(run())
    yield
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

def create_app():
    app = web.Application(client_max_size=MAX_PACKET)
    app.router.add_get("/", health)
    app.router.add_get("/health", health)
    app.router.add_get("/ws", ws_handler)
    app.cleanup_ctx.append(cleanup_loop)
    return app

if __name__ == "__main__":
    web.run_app(create_app(), host="0.0.0.0", port=int(os.environ.get("PORT", "8080")), access_log=None)
