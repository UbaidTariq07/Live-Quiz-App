# Live Quiz App

A browser-based, real-time quiz for one host and up to 100 players per room.
The app uses Flask-SocketIO and stores recoverable single-instance room state
in SQLite.

## Run locally

PowerShell:

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
$env:QUIZ_EDITOR_PASSWORD = "choose-a-long-unique-password"
$env:SECRET_KEY = "another-long-random-value"
python app.py
```

Open `http://localhost:5000`. The question editor at `/questions` requires
`QUIZ_EDITOR_PASSWORD`; it is intentionally disabled if that setting is absent.

## How a quiz works

- A host creates a six-character room code and receives a private host key.
  The key is saved in that browser and must be copied before moving to another
  device. The room code alone never grants host control.
- Players may join only while the room is in the lobby. A player rejoin token
  is stored locally so a reconnect retains the score.
- The server, not the browser, enforces the question deadline. A late answer
  scores zero and does not affect answer counts.
- Players see whether they were correct only after the host chooses **Show
  Answer**, which prevents early answer sharing.
- The host can end a quiz early, run the same room again with scores reset, or
  close the room from the final leaderboard.
- Questions are copied into the room when a quiz starts. Editing the question
  bank never changes a live quiz.

## Production configuration

Set these environment variables before starting the process:

| Variable | Required | Purpose |
| --- | --- | --- |
| `APP_ENV=production` | Yes in production | Enables production safeguards and secure session cookies. |
| `SECRET_KEY` | Yes in production | Long random Flask session signing key. |
| `QUIZ_EDITOR_PASSWORD` | Yes to edit questions | Password for the question editor. |
| `SOCKETIO_CORS_ORIGINS` | Optional | Comma-separated allowed web origins; leave unset for same-origin only. |
| `SOCKETIO_ASYNC_MODE` | Optional | Flask-SocketIO mode; defaults to portable `threading` with `simple-websocket`. |
| `QUIZ_STATE_DB` | Optional | Path to the SQLite state database. |
| `MAX_PLAYERS_PER_ROOM` | Optional | Room capacity, 1-500; defaults to 100. |
| `ROOM_TTL_SECONDS` | Optional | Maximum room lifetime; defaults to 12 hours. |

Keep `SECRET_KEY`, the editor password, the SQLite database, and host recovery
keys out of version control. Put the site behind HTTPS in production.

SQLite persistence lets a **single server process** restore rooms after a
restart. It is not a horizontally scalable Socket.IO state store. For multiple
web processes or instances, move both live room state and Socket.IO message
routing to Redis (or an equivalent shared service) before scaling out.

## Tests

```powershell
python -m unittest discover -s tests -v
```

The tests cover question validation, editor access, host authorization, and
server-side deadline enforcement.
