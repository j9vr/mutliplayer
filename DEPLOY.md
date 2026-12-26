# Dead Zone public relay

This small server runs only room membership and network message forwarding.
The actual game remains host-authoritative. Friends never connect directly
to the host's network.

## Deploy one relay (administrator only)
1. Put the contents of this `relay` folder in a dedicated Git repository.
   Choose private visibility if supported by the hosting provider.
2. Create a single Python web service on a host supporting persistent
   WebSocket connections (Render is one option). Use:
   - Build: `pip install -r requirements.txt`
   - Start: `python server.py`
   - Health check: `/health`
   - One instance only (rooms are held in its memory).
   - `MAX_ROOMS=64` is optional; lower it for small hobby deployments.
   - The server reads the provider's `PORT` environment variable.
   Use the provider's free hobby plan if available; check usage and billing
   limits and do not enable unapproved paid resources.
3. After the public HTTPS deployment is healthy, take its HTTPS URL, change
   the prefix to `wss://`, and append `/ws`. Example format:
   `wss://your-service-name.onrender.com/ws`.
4. Put that exact URL in the game's `relay_config.cfg`:
   [online]
   url="wss://your-service-name.onrender.com/ws"
5. Distribute the same game project/export with this configuration to everyone.
   No players need to enter a URL, host IP, port, or server credentials.
   Open Multiplayer > Create Room or enter the eight-character joining code.

The provider may temporarily put a free instance to sleep; the client waits
up to 90 seconds for a cold start. Public WebSocket connections need TLS. Rooms
are intentionally ephemeral: server restarts end matches. Waiting rooms expire
after 20 minutes and active rooms after two hours. No database or API secret
is required.

## Local development
Use Python 3.12+:
```
python -m pip install -r requirements.txt
python server.py
```
Set `[online] url="ws://127.0.0.1:8080/ws"` for testing on the same computer.
The application allows plaintext WebSocket only on localhost. Run four game
instances and join by code. `python test_protocol.py` verifies capacity, code
lookup, server-bound sender identity, room locking and host-only snapshots.

## Production cautions
Hobby relay, not a commercial matchmaking service. It has randomized codes,
room capacity, packet size/rate limits, connection timeouts and role checks.
There is no account system or public room browser. Share room codes only
with intended players. This design intentionally cannot resume a match after
server restart. Do not run multiple replica instances without adding shared
room coordination. Review bandwidth and usage before large-scale public release.
