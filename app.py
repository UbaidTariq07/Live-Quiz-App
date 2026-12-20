"""A small, secure-by-default live quiz application.

Run locally with ``python app.py`` after installing requirements.txt. Set
QUIZ_EDITOR_PASSWORD before opening /questions. See README.md for production
configuration.
"""

import copy
import hmac
import json
import math
import os
import random
import re
import secrets
import sqlite3
import threading
import time
import uuid
from collections import defaultdict, deque

from flask import Flask, jsonify, render_template, request, session
from flask_socketio import SocketIO, emit, join_room


BASE_DIR = os.path.dirname(os.path.abspath(__file__))
QUESTIONS_FILE = os.path.join(BASE_DIR, "questions.json")
STATE_DB = os.environ.get("QUIZ_STATE_DB", os.path.join(BASE_DIR, "quiz_state.sqlite3"))
IS_PRODUCTION = os.environ.get("APP_ENV", "development").lower() in {"production", "prod"}


def env_int(name, default, minimum, maximum):
    """Read a bounded integer setting, falling back safely on bad input."""
    try:
        value = int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default
    return min(maximum, max(minimum, value))


def socketio_origins():
    configured = os.environ.get("SOCKETIO_CORS_ORIGINS", "").strip()
    if not configured:
        # Flask-SocketIO's default: only the same origin may connect.
        return None
    return [origin.strip() for origin in configured.split(",") if origin.strip()]


secret_key = os.environ.get("SECRET_KEY")
if IS_PRODUCTION and not secret_key:
    raise RuntimeError("SECRET_KEY must be configured when APP_ENV=production")

app = Flask(__name__)
app.config.update(
    SECRET_KEY=secret_key or secrets.token_urlsafe(48),
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    SESSION_COOKIE_SECURE=IS_PRODUCTION,
)
# Threading + simple-websocket is portable and avoids implicitly selecting a
# deprecated Eventlet installation that may happen to be on the host machine.
SOCKETIO_ASYNC_MODE = os.environ.get("SOCKETIO_ASYNC_MODE", "threading").strip() or "threading"
socketio = SocketIO(app, cors_allowed_origins=socketio_origins(), async_mode=SOCKETIO_ASYNC_MODE)

# Editor access is deliberately unavailable until an operator configures it.
EDITOR_PASSWORD = os.environ.get("QUIZ_EDITOR_PASSWORD")
EDITOR_SESSION_SECONDS = env_int("EDITOR_SESSION_SECONDS", 60 * 60 * 8, 60, 60 * 60 * 24)

ROOM_CODE_LENGTH = 6
ROOM_CODE_RE = re.compile(rf"[A-Z2-9]{{{ROOM_CODE_LENGTH}}}")
MAX_PLAYERS = env_int("MAX_PLAYERS_PER_ROOM", 100, 1, 500)
HOST_GRACE_SECONDS = env_int("HOST_GRACE_SECONDS", 5 * 60, 30, 60 * 60)
CLEANUP_INTERVAL_SECONDS = env_int("CLEANUP_INTERVAL_SECONDS", 30, 5, 300)
ROOM_TTL_SECONDS = env_int("ROOM_TTL_SECONDS", 12 * 60 * 60, 5 * 60, 7 * 24 * 60 * 60)
FINISHED_ROOM_TTL_SECONDS = env_int("FINISHED_ROOM_TTL_SECONDS", 30 * 60, 60, 24 * 60 * 60)
MAX_QUESTIONS = 100
MIN_OPTIONS = 2
MAX_OPTIONS = 12
MIN_TIME_LIMIT = 5
MAX_TIME_LIMIT = 300

# In-process state makes Socket.IO routing fast; a SQLite snapshot makes a
# single-instance restart recoverable. Horizontal scaling still needs Redis.
rooms = {}
sid_to_player = {}
sid_to_host = {}
state_lock = threading.RLock()
background_lock = threading.Lock()
background_started = False
rate_buckets = defaultdict(deque)


class ValidationError(ValueError):
    """A malformed question or socket payload supplied by a client."""


def normalize_room_code(value):
    if not isinstance(value, str):
        return None
    code = value.strip().upper()
    return code if ROOM_CODE_RE.fullmatch(code) else None


def validate_questions(payload):
    """Validate and normalize the on-disk/editor question schema."""
    if not isinstance(payload, list):
        raise ValidationError("Questions must be a JSON list.")
    if not 1 <= len(payload) <= MAX_QUESTIONS:
        raise ValidationError(f"Provide between 1 and {MAX_QUESTIONS} questions.")

    normalized = []
    required_keys = {"question", "options", "correct", "time_limit"}
    for index, raw_question in enumerate(payload, start=1):
        label = f"Question {index}"
        if not isinstance(raw_question, dict):
            raise ValidationError(f"{label} must be an object.")
        if not required_keys.issubset(raw_question):
            raise ValidationError(f"{label} is missing required fields.")

        question = raw_question["question"]
        options = raw_question["options"]
        correct = raw_question["correct"]
        time_limit = raw_question["time_limit"]

        if not isinstance(question, str) or not (1 <= len(question.strip()) <= 500):
            raise ValidationError(f"{label} needs 1-500 characters of question text.")
        if not isinstance(options, list) or not MIN_OPTIONS <= len(options) <= MAX_OPTIONS:
            raise ValidationError(f"{label} needs {MIN_OPTIONS}-{MAX_OPTIONS} options.")
        if any(not isinstance(option, str) or not option.strip() or len(option.strip()) > 200 for option in options):
            raise ValidationError(f"{label} has an empty or overly long option.")
        if not isinstance(correct, list) or not correct:
            raise ValidationError(f"{label} needs at least one correct answer.")
        if any(type(choice) is not int or choice < 0 or choice >= len(options) for choice in correct):
            raise ValidationError(f"{label} has an invalid correct-answer selection.")
        if len(set(correct)) != len(correct):
            raise ValidationError(f"{label} repeats a correct-answer selection.")
        if type(time_limit) is not int or not MIN_TIME_LIMIT <= time_limit <= MAX_TIME_LIMIT:
            raise ValidationError(
                f"{label} needs a whole-number time limit between {MIN_TIME_LIMIT} and {MAX_TIME_LIMIT} seconds."
            )

        normalized.append(
            {
                "question": question.strip(),
                "options": [option.strip() for option in options],
                "correct": sorted(correct),
                "time_limit": time_limit,
            }
        )
    return normalized


def load_questions():
    try:
        with open(QUESTIONS_FILE, "r", encoding="utf-8") as question_file:
            return validate_questions(json.load(question_file))
    except FileNotFoundError as error:
        raise RuntimeError("questions.json is missing.") from error
    except json.JSONDecodeError as error:
        raise RuntimeError(f"questions.json is not valid JSON: {error.msg}") from error


def write_questions(questions):
    """Atomically replace the question file only after successful validation."""
    temporary_path = f"{QUESTIONS_FILE}.{secrets.token_hex(8)}.tmp"
    try:
        with state_lock:
            with open(temporary_path, "w", encoding="utf-8") as question_file:
                json.dump(questions, question_file, indent=2, ensure_ascii=False)
                question_file.write("\n")
            os.replace(temporary_path, QUESTIONS_FILE)
    finally:
        if os.path.exists(temporary_path):
            os.remove(temporary_path)


def initialize_state_db():
    os.makedirs(os.path.dirname(os.path.abspath(STATE_DB)), exist_ok=True)
    with sqlite3.connect(STATE_DB, timeout=5) as connection:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS room_state (
                code TEXT PRIMARY KEY,
                payload TEXT NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )


def serializable_room(room):
    saved = copy.deepcopy(room)
    # Socket IDs are process-local and must never be restored after a restart.
    saved["host_sid"] = None
    for player in saved["players"].values():
        player["sid"] = None
    return saved


def persist_room(code):
    room = rooms.get(code)
    if room is None:
        return
    payload = json.dumps(serializable_room(room), separators=(",", ":"))
    with state_lock, sqlite3.connect(STATE_DB, timeout=5) as connection:
        connection.execute(
            """
            INSERT INTO room_state (code, payload, updated_at) VALUES (?, ?, ?)
            ON CONFLICT(code) DO UPDATE SET payload=excluded.payload, updated_at=excluded.updated_at
            """,
            (code, payload, time.time()),
        )


def delete_persisted_room(code):
    with state_lock, sqlite3.connect(STATE_DB, timeout=5) as connection:
        connection.execute("DELETE FROM room_state WHERE code = ?", (code,))


def restore_rooms():
    """Restore valid snapshots and give a disconnected host its grace period."""
    now = time.time()
    expired_codes = []
    with sqlite3.connect(STATE_DB, timeout=5) as connection:
        rows = connection.execute("SELECT code, payload FROM room_state").fetchall()

    for code, payload in rows:
        try:
            room = json.loads(payload)
            if not normalize_room_code(code) or not isinstance(room, dict):
                raise ValueError
            if not isinstance(room.get("players"), dict) or not isinstance(room.get("host_token"), str):
                raise ValueError
            if room.get("state") not in {"lobby", "question", "results", "finished"}:
                raise ValueError
            if now - float(room.get("created_at", 0)) > ROOM_TTL_SECONDS:
                expired_codes.append(code)
                continue
            room.setdefault("questions", [])
            room.setdefault("answers", {})
            room.setdefault("current_q", -1)
            room.setdefault("last_activity", now)
            room["host_sid"] = None
            room["host_last_seen"] = now
            for player in room["players"].values():
                if not isinstance(player, dict) or not isinstance(player.get("rejoin_token"), str):
                    raise ValueError
                player["sid"] = None
                player.setdefault("score", 0)
            rooms[code] = room
        except (TypeError, ValueError, json.JSONDecodeError):
            expired_codes.append(code)

    for code in expired_codes:
        delete_persisted_room(code)


def touch(room):
    room["last_activity"] = time.time()


def allow_rate(action, limit, window_seconds=60):
    """Small in-process limiter for room discovery and password guessing."""
    key = f"{action}:{request.remote_addr or 'unknown'}"
    now = time.time()
    bucket = rate_buckets[key]
    while bucket and bucket[0] <= now - window_seconds:
        bucket.popleft()
    if len(bucket) >= limit:
        return False
    bucket.append(now)
    return True


def generate_room_code():
    alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
    while True:
        code = "".join(random.choices(alphabet, k=ROOM_CODE_LENGTH))
        if code not in rooms:
            return code


def player_list_payload(room):
    return [
        {"name": player["name"], "score": player["score"], "online": player["sid"] is not None}
        for player in room["players"].values()
    ]


def leaderboard_payload(room):
    ranked = sorted(room["players"].values(), key=lambda player: (-player["score"], player["name"].casefold()))
    return [{"name": player["name"], "score": player["score"]} for player in ranked]


def player_rank_payload(room, player_id):
    ranked = sorted(
        room["players"].items(),
        key=lambda item: (-item[1]["score"], item[1]["name"].casefold()),
    )
    rank = next(index for index, (ranked_id, _player) in enumerate(ranked, start=1) if ranked_id == player_id)
    return {"rank": rank, "total_players": len(ranked)}


def current_question(room):
    index = room["current_q"]
    questions = room["questions"]
    if not 0 <= index < len(questions):
        return None
    return questions[index]


def question_payload(room, remaining_seconds=None):
    question = current_question(room)
    if question is None:
        raise ValidationError("There is no active question.")
    if remaining_seconds is None:
        remaining_seconds = max(0, math.ceil(room["question_deadline"] - time.time()))
    return {
        "question": question["question"],
        "options": question["options"],
        "time_limit": remaining_seconds,
        "q_number": room["current_q"] + 1,
        "total_questions": len(room["questions"]),
        "multi_select": len(question["correct"]) > 1,
    }


def score_answer(question, choices, time_taken):
    """Exact-match scoring, with server-enforced deadline handling."""
    if time_taken >= question["time_limit"]:
        return False, 0
    correct = set(choices) == set(question["correct"])
    if not correct:
        return False, 0
    bonus = max(0, 1 - (time_taken / question["time_limit"]))
    return True, int(500 + 500 * bonus)


def question_results_payload(room):
    question = current_question(room)
    counts = [0] * len(question["options"])
    for answer in room["answers"].values():
        for selected in answer["choices"]:
            counts[selected] += 1
    return {
        "options": question["options"],
        "counts": counts,
        "correct_indices": question["correct"],
        "answered": len(room["answers"]),
        "total_players": len(room["players"]),
        "leaderboard": leaderboard_payload(room),
    }


def feedback_payload(room, player_id):
    question = current_question(room)
    player = room["players"][player_id]
    answer = room["answers"].get(player_id)
    return {
        "correct": bool(answer and answer["correct"]),
        "points_earned": answer["points_earned"] if answer else 0,
        "total_score": player["score"],
        "correct_options": [question["options"][index] for index in question["correct"]],
        "timed_out": bool(answer and answer["timed_out"]),
        **player_rank_payload(room, player_id),
    }


def emit_player_feedback(room):
    for player_id, player in room["players"].items():
        if player["sid"]:
            socketio.emit("question_feedback", feedback_payload(room, player_id), to=player["sid"])


def emit_host_error(message):
    emit("host_error", {"message": message})


def authorized_host(data):
    if not isinstance(data, dict):
        emit_host_error("Invalid host request.")
        return None, None
    code = normalize_room_code(data.get("code"))
    if not code:
        emit_host_error("Invalid room code.")
        return None, None
    room = rooms.get(code)
    if not room or sid_to_host.get(request.sid) != code or room.get("host_sid") != request.sid:
        emit_host_error("Only this room's authenticated host can do that.")
        return None, None
    return code, room


def valid_answer_choices(raw_choices, option_count):
    if not isinstance(raw_choices, list):
        raise ValidationError("Answers must be a list of option numbers.")
    if len(raw_choices) > option_count:
        raise ValidationError("Too many answer choices.")
    if any(type(choice) is not int or choice < 0 or choice >= option_count for choice in raw_choices):
        raise ValidationError("An answer choice is invalid.")
    if len(set(raw_choices)) != len(raw_choices):
        raise ValidationError("An answer choice was repeated.")
    return sorted(raw_choices)


def close_room(code, message):
    if code not in rooms:
        return
    socketio.emit("room_closed", {"message": message}, room=code)
    for sid, (room_code, _player_id) in list(sid_to_player.items()):
        if room_code == code:
            sid_to_player.pop(sid, None)
    for sid, hosted_code in list(sid_to_host.items()):
        if hosted_code == code:
            sid_to_host.pop(sid, None)
    rooms.pop(code, None)
    delete_persisted_room(code)


def cleanup_abandoned_rooms():
    while True:
        socketio.sleep(CLEANUP_INTERVAL_SECONDS)
        now = time.time()
        for code, room in list(rooms.items()):
            too_old = now - room["created_at"] > ROOM_TTL_SECONDS
            finished_too_old = room["state"] == "finished" and now - room["last_activity"] > FINISHED_ROOM_TTL_SECONDS
            host_gone = (
                room["host_sid"] is None
                and room["host_last_seen"] is not None
                and now - room["host_last_seen"] > HOST_GRACE_SECONDS
            )
            if too_old or finished_too_old or host_gone:
                close_room(code, "This quiz room is no longer available.")


def ensure_background_task():
    global background_started
    with background_lock:
        if not background_started:
            socketio.start_background_task(cleanup_abandoned_rooms)
            background_started = True


def editor_is_authenticated():
    expires_at = session.get("editor_expires_at")
    return bool(session.get("is_editor") and isinstance(expires_at, (int, float)) and expires_at > time.time())


def editor_api_access(require_csrf=False):
    if not EDITOR_PASSWORD:
        return jsonify(message="Question editing is disabled until QUIZ_EDITOR_PASSWORD is configured."), 503
    if not editor_is_authenticated():
        return jsonify(message="Editor sign-in required."), 401
    if require_csrf:
        submitted = request.headers.get("X-CSRF-Token", "")
        expected = session.get("csrf_token", "")
        if not isinstance(submitted, str) or not isinstance(expected, str) or not hmac.compare_digest(submitted, expected):
            return jsonify(message="Invalid editor session token."), 403
    return None


@app.after_request
def set_security_headers(response):
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("X-Frame-Options", "DENY")
    response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    response.headers.setdefault(
        "Content-Security-Policy",
        "default-src 'self'; script-src 'self' 'unsafe-inline' https://cdn.socket.io; "
        "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; "
        "font-src https://fonts.gstatic.com; connect-src 'self' ws: wss:; base-uri 'self'; frame-ancestors 'none'",
    )
    return response


@app.before_request
def start_cleanup_for_http_requests():
    ensure_background_task()


@app.route("/")
def landing():
    return render_template("index.html")


@app.route("/join")
def player_join():
    return render_template("player.html", room_code_length=ROOM_CODE_LENGTH)


@app.route("/host")
def host():
    return render_template("host.html", room_code_length=ROOM_CODE_LENGTH)


@app.route("/questions")
def questions_editor():
    if not EDITOR_PASSWORD or not editor_is_authenticated():
        return render_template("editor_login.html", editor_enabled=bool(EDITOR_PASSWORD))
    return render_template("questions.html", csrf_token=session["csrf_token"])


@app.route("/api/editor/login", methods=["POST"])
def editor_login():
    if not EDITOR_PASSWORD:
        return jsonify(message="Question editing has not been configured by the server owner."), 503
    if not allow_rate("editor-login", 10):
        return jsonify(message="Too many sign-in attempts. Try again shortly."), 429
    data = request.get_json(silent=True)
    password = data.get("password") if isinstance(data, dict) else None
    if not isinstance(password, str) or not hmac.compare_digest(password, EDITOR_PASSWORD):
        return jsonify(message="Incorrect editor password."), 401
    session.clear()
    session["is_editor"] = True
    session["editor_expires_at"] = time.time() + EDITOR_SESSION_SECONDS
    session["csrf_token"] = secrets.token_urlsafe(32)
    return jsonify(message="Signed in."), 200


@app.route("/api/editor/logout", methods=["POST"])
def editor_logout():
    denied = editor_api_access(require_csrf=True)
    if denied:
        return denied
    session.clear()
    return jsonify(message="Signed out."), 200


@app.route("/api/questions", methods=["GET"])
def get_questions():
    denied = editor_api_access()
    if denied:
        return denied
    try:
        return jsonify(load_questions())
    except RuntimeError as error:
        return jsonify(message=str(error)), 500


@app.route("/api/questions", methods=["POST"])
def save_questions():
    denied = editor_api_access(require_csrf=True)
    if denied:
        return denied
    try:
        questions = validate_questions(request.get_json(silent=True))
        write_questions(questions)
    except (ValidationError, RuntimeError, OSError) as error:
        return jsonify(message=str(error)), 400
    return jsonify(message="saved"), 200


@socketio.on("connect")
def handle_connect():
    ensure_background_task()


@socketio.on("host_create_room")
def handle_create_room():
    if not allow_rate("room-create", 10):
        emit_host_error("Too many rooms created. Please wait a minute.")
        return
    if request.sid in sid_to_host or request.sid in sid_to_player:
        emit_host_error("Open a new browser tab to create another room.")
        return

    code = generate_room_code()
    now = time.time()
    room = {
        "players": {}, "questions": [], "current_q": -1, "question_started_at": None,
        "question_deadline": None, "answers": {}, "state": "lobby", "host_sid": request.sid,
        "host_token": secrets.token_urlsafe(32), "host_last_seen": None,
        "created_at": now, "last_activity": now,
    }
    rooms[code] = room
    join_room(code)
    sid_to_host[request.sid] = code
    persist_room(code)
    emit("room_created", {"code": code, "host_token": room["host_token"]})


@socketio.on("host_rejoin_room")
def handle_host_rejoin(data):
    if not isinstance(data, dict):
        emit("host_rejoin_error", {"message": "Invalid rejoin request."})
        return
    code = normalize_room_code(data.get("code"))
    token = data.get("host_token")
    room = rooms.get(code) if code else None
    if not room or not isinstance(token, str) or not hmac.compare_digest(token, room["host_token"]):
        emit("host_rejoin_error", {"message": "The room code or private host key is incorrect."})
        return
    already_hosting = sid_to_host.get(request.sid)
    if already_hosting and already_hosting != code:
        emit("host_rejoin_error", {"message": "This browser is already hosting another room."})
        return
    if request.sid in sid_to_player:
        emit("host_rejoin_error", {"message": "A player connection cannot become the host."})
        return

    previous_sid = room.get("host_sid")
    if previous_sid and previous_sid != request.sid:
        sid_to_host.pop(previous_sid, None)
    room["host_sid"] = request.sid
    room["host_last_seen"] = None
    sid_to_host[request.sid] = code
    join_room(code)
    touch(room)
    persist_room(code)

    payload = {"code": code, "state": room["state"], "players": player_list_payload(room)}
    if room["state"] == "question":
        payload["question"] = question_payload(room)
        payload["answered"] = len(room["answers"])
        payload["total_players"] = len(room["players"])
    elif room["state"] == "results":
        payload["results"] = question_results_payload(room)
    elif room["state"] == "finished":
        payload["leaderboard"] = leaderboard_payload(room)
    emit("host_rejoined", payload)


@socketio.on("host_start_quiz")
def handle_start_quiz(data):
    code, room = authorized_host(data)
    if not room:
        return
    if room["state"] not in {"lobby", "finished"}:
        emit_host_error("This quiz is already in progress.")
        return
    try:
        room["questions"] = copy.deepcopy(load_questions())
    except RuntimeError as error:
        emit_host_error(str(error))
        return
    for player in room["players"].values():
        player["score"] = 0
    room["current_q"] = -1
    room["answers"] = {}
    room["question_started_at"] = None
    room["question_deadline"] = None
    send_next_question(code, room)


@socketio.on("host_next_question")
def handle_next_question(data):
    code, room = authorized_host(data)
    if not room:
        return
    if room["state"] != "results":
        emit_host_error("Show the results before moving to the next question.")
        return
    send_next_question(code, room)


def send_next_question(code, room):
    room["current_q"] += 1
    room["answers"] = {}
    if room["current_q"] >= len(room["questions"]):
        finish_quiz(code, room)
        return

    question = current_question(room)
    room["state"] = "question"
    room["question_started_at"] = time.time()
    room["question_deadline"] = room["question_started_at"] + question["time_limit"]
    touch(room)
    persist_room(code)
    socketio.emit("new_question", question_payload(room, question["time_limit"]), room=code)


def finish_quiz(code, room):
    room["state"] = "finished"
    room["question_started_at"] = None
    room["question_deadline"] = None
    touch(room)
    persist_room(code)
    socketio.emit("quiz_over", {"leaderboard": leaderboard_payload(room)}, room=code)


@socketio.on("host_show_results")
def handle_show_results(data):
    code, room = authorized_host(data)
    if not room:
        return
    if room["state"] != "question":
        emit_host_error("There is no active question to reveal.")
        return
    room["state"] = "results"
    touch(room)
    persist_room(code)
    emit("question_results", question_results_payload(room))
    emit_player_feedback(room)


@socketio.on("host_end_quiz")
def handle_end_quiz(data):
    code, room = authorized_host(data)
    if not room:
        return
    if room["state"] not in {"question", "results"}:
        emit_host_error("There is no in-progress quiz to end.")
        return
    finish_quiz(code, room)


@socketio.on("host_close_room")
def handle_close_room(data):
    code, room = authorized_host(data)
    if not room:
        return
    close_room(code, "The host closed this quiz room.")


@socketio.on("player_join_room")
def handle_player_join(data):
    if not allow_rate("room-join", 30):
        emit("join_error", {"message": "Too many join attempts. Try again shortly."})
        return
    if not isinstance(data, dict) or request.sid in sid_to_host:
        emit("join_error", {"message": "Invalid join request."})
        return
    code = normalize_room_code(data.get("code"))
    name = data.get("name")
    if not code or not isinstance(name, str):
        emit("join_error", {"message": "Enter a valid name and room code."})
        return
    name = " ".join(name.split())[:20]
    if not name:
        emit("join_error", {"message": "Enter a display name."})
        return
    room = rooms.get(code)
    if not room:
        emit("join_error", {"message": "Room not found. Check the code."})
        return

    player_id = data.get("player_id")
    rejoin_token = data.get("rejoin_token")
    is_rejoin = (
        isinstance(player_id, str) and isinstance(rejoin_token, str) and player_id in room["players"]
        and hmac.compare_digest(rejoin_token, room["players"][player_id]["rejoin_token"])
    )
    if not is_rejoin:
        if room["state"] != "lobby":
            emit("join_error", {"message": "This quiz has already started. New players cannot join mid-game."})
            return
        if len(room["players"]) >= MAX_PLAYERS:
            emit("join_error", {"message": "This room is full."})
            return
        if any(player["name"].casefold() == name.casefold() for player in room["players"].values()):
            emit("join_error", {"message": "That display name is already in use in this room."})
            return
        player_id = uuid.uuid4().hex
        rejoin_token = secrets.token_urlsafe(24)
        room["players"][player_id] = {"name": name, "score": 0, "sid": request.sid, "rejoin_token": rejoin_token}
    else:
        player = room["players"][player_id]
        previous_sid = player.get("sid")
        if previous_sid and previous_sid != request.sid:
            sid_to_player.pop(previous_sid, None)
        player["sid"] = request.sid

    join_room(code)
    sid_to_player[request.sid] = (code, player_id)
    touch(room)
    persist_room(code)
    player = room["players"][player_id]
    emit("joined_room", {"code": code, "name": player["name"], "player_id": player_id, "rejoin_token": player["rejoin_token"]})
    socketio.emit("player_list_update", {"players": player_list_payload(room)}, room=code)

    if room["state"] == "finished":
        emit("quiz_over", {"leaderboard": leaderboard_payload(room)})
    elif room["state"] == "question":
        if player_id in room["answers"]:
            answer = room["answers"][player_id]
            emit("answer_received", {"timed_out": answer["timed_out"]})
        else:
            emit("new_question", question_payload(room))
    elif room["state"] == "results":
        emit("question_feedback", feedback_payload(room, player_id))


@socketio.on("player_submit_answer")
def handle_submit_answer(data):
    lookup = sid_to_player.get(request.sid)
    if not lookup or not isinstance(data, dict):
        emit("answer_rejected", {"message": "Your player session is not valid."})
        return
    code, player_id = lookup
    if normalize_room_code(data.get("code")) != code:
        emit("answer_rejected", {"message": "That answer was sent to the wrong room."})
        return
    room = rooms.get(code)
    if not room or room["state"] != "question":
        emit("answer_rejected", {"message": "Answering is closed for this question."})
        return
    if player_id in room["answers"]:
        answer = room["answers"][player_id]
        emit("answer_received", {"timed_out": answer["timed_out"]})
        return

    question = current_question(room)
    try:
        choices = valid_answer_choices(data.get("choices"), len(question["options"]))
    except ValidationError as error:
        emit("answer_rejected", {"message": str(error)})
        return

    now = time.time()
    time_taken = now - room["question_started_at"]
    timed_out = now >= room["question_deadline"]
    if timed_out:
        # A delayed client may record a timeout, but can never add late votes or points.
        choices = []
        correct, points = False, 0
    else:
        correct, points = score_answer(question, choices, time_taken)
    if points:
        room["players"][player_id]["score"] += points
    room["answers"][player_id] = {
        "choices": choices, "time_taken": min(time_taken, question["time_limit"]),
        "points_earned": points, "correct": correct, "timed_out": timed_out,
    }
    touch(room)
    persist_room(code)
    emit("answer_received", {"timed_out": timed_out})
    socketio.emit("answer_count_update", {"answered": len(room["answers"]), "total": len(room["players"])}, room=code)


@socketio.on("disconnect")
def handle_disconnect():
    host_code = sid_to_host.pop(request.sid, None)
    if host_code:
        room = rooms.get(host_code)
        if room and room.get("host_sid") == request.sid:
            room["host_sid"] = None
            room["host_last_seen"] = time.time()
            persist_room(host_code)
        return

    lookup = sid_to_player.pop(request.sid, None)
    if not lookup:
        return
    code, player_id = lookup
    room = rooms.get(code)
    if not room or player_id not in room["players"]:
        return
    if room["players"][player_id].get("sid") == request.sid:
        room["players"][player_id]["sid"] = None
        touch(room)
        persist_room(code)
        socketio.emit("player_list_update", {"players": player_list_payload(room)}, room=code)


# Fail fast for an invalid shipped questions.json, then recover saved rooms.
load_questions()
initialize_state_db()
restore_rooms()


if __name__ == "__main__":
    import webbrowser

    port = env_int("PORT", 5000, 1, 65535)
    debug = not IS_PRODUCTION and os.environ.get("FLASK_DEBUG", "").lower() in {"1", "true", "yes"}
    ensure_background_task()
    if not IS_PRODUCTION and os.environ.get("OPEN_BROWSER", "1").lower() not in {"0", "false", "no"}:
        threading.Timer(1.0, lambda: webbrowser.open(f"http://localhost:{port}/")).start()
    # Avoid a second cleanup task in Werkzeug's development reloader.
    socketio.run(app, debug=debug, use_reloader=False, host="0.0.0.0", port=port)
