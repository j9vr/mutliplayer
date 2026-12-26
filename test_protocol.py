"""Local protocol-level checks. No external hosting or account required."""
import asyncio
import struct
from aiohttp import ClientSession, web
from server import create_app

async def main():
    runner = web.AppRunner(create_app())
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    url = f"http://127.0.0.1:{port}/ws"
    async with ClientSession() as s:
        sockets = []
        async def new():
            ws = await s.ws_connect(url)
            sockets.append(ws)
            return ws
        async def msg(ws):
            return await ws.receive_json(timeout=3)
        host = await new()
        await host.send_json({"op":"create","mode":0})
        room = await msg(host)
        code = room["code"]
        assert len(code) == 8 and room["id"] == 1
        bad = await new()
        await bad.send_json({"op":"join","code":"22222222" if code != "22222222" else "33333333"})
        assert (await msg(bad))["op"] == "error"
        peers = []
        for i in range(3):
            w = await new()
            await w.send_json({"op":"join","code":code})
            for receiver in [host, *peers, w]:
                info = await msg(receiver)
                assert info["op"]=="room" and len(info["ids"])==i+2
            peers.append(w)
        extra = await new()
        await extra.send_json({"op":"join","code":code})
        assert (await msg(extra))["message"] == "Room is full."
        await host.send_json({"op":"start","mode":1,"round":1})
        for w in peers:
            assert (await msg(w))["op"]=="start"
            assert (await msg(w))["op"]=="room"
        assert (await msg(host))["started"]
        # Late joining is forbidden and user input is tagged by relay membership.
        await extra.send_json({"op":"join","code":code})
        assert "started" in (await msg(extra))["message"]
        payload = b"\x01"+struct.pack("<ffffB",1.,0.,1.,0.,3)
        await peers[0].send_bytes(payload)
        received = (await host.receive(timeout=3)).data
        assert received[:2] == b"\x01\x02" and received[2:]==payload[1:]
        # Client cannot masquerade as host/forward a world frame.
        await peers[0].send_bytes(b"\x03" + struct.pack("<III",1,1,9)+b"forged")
        await host.send_bytes(b"\x03"+struct.pack("<III",1,1,9)+b"real")
        for w in peers:
            assert (await w.receive(timeout=3)).data.endswith(b"real")
        await peers[1].send_bytes(b"\x02reload")
        assert (await host.receive(timeout=3)).data==b"\x02\x03reload"
        for w in reversed(sockets):
            await w.close()
    await runner.cleanup()
    print("Protocol checks passed: code, capacity, lock, membership, host-only snapshots.")

if __name__=="__main__":
    asyncio.run(main())
