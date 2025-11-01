
# This file runs two servers together:
#   1️⃣ HTTP Server → serves the HTML/CSS/JS files (login/register/chat pages)
#   2️⃣ WebSocket Server → handles live two-way messaging between users
# --------------------------------------------------------------

import asyncio                # Runs multiple async tasks (WebSocket + HTTP together)
import websockets              # Enables real-time two-way communication
import json                    # Handles JSON data (send/receive structured messages)
import socket                  # Used to find the LAN (Wi-Fi) IP address
from http.server import SimpleHTTPRequestHandler, HTTPServer  # For serving static web pages
from threading import Thread    # Runs the HTTP server in parallel with WebSocket server
import os
from urllib.parse import parse_qs   # Parses form data from POST requests
from http import cookies            # Handles browser cookies for user sessions
import uuid                         # Generates unique session IDs
from datetime import datetime       # Provides timestamps for messages
import sqlite3                      # Stores chat messages in a local database


# ==============================================================
# 🧩 DATABASE SETUP (SQLite)
# ==============================================================
DB_FILE = "chat.db"
# check_same_thread=False → allows the same DB connection to be used in different threads
_db_conn = sqlite3.connect(DB_FILE, check_same_thread=False)
_db_cur = _db_conn.cursor()

# Create a table to store messages (if not already created)
_db_cur.execute("""
CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,  -- unique message ID
    sender TEXT NOT NULL,                  -- who sent the message
    receiver TEXT,                         -- who received it (NULL = group chat)
    message TEXT NOT NULL,                 -- message text
    timestamp TEXT NOT NULL                -- when it was sent
)
""")
_db_conn.commit()


# ==============================================================
# 💾 DATABASE FUNCTIONS
# ==============================================================

def save_message_to_db(sender, receiver, message, timestamp):
    """Saves a new message into the database."""
    _db_cur.execute(
        "INSERT INTO messages (sender, receiver, message, timestamp) VALUES (?, ?, ?, ?)",
        (sender, receiver, message, timestamp)
    )
    _db_conn.commit()


def get_history_rows_for_user(username):
    """
    Returns all messages relevant to this user:
      - All group messages (receiver IS NULL)
      - All private messages where the user is sender or receiver
    """
    _db_cur.execute("""
        SELECT sender, receiver, message, timestamp
        FROM messages
        WHERE receiver IS NULL
           OR receiver = ?
           OR sender = ?
        ORDER BY id ASC
    """, (username, username))
    return _db_cur.fetchall()


def build_history_payload(username):
    """
    Converts DB rows into a list of dictionaries:
    Each message → {type, from, to, message, time}
    Used when a user connects to load chat history.
    """
    rows = get_history_rows_for_user(username)
    messages = []

    for sender, receiver, message, timestamp in rows:
        msg_type = "group" if receiver is None else "private"
        messages.append({
            "type": msg_type,
            "from": sender,
            "to": receiver,
            "message": message,
            "time": timestamp
        })
    return messages


def build_group_private_structure(username):
    """
    Builds an organized dictionary for /get_chat_history HTTP API.
    Returns:
    {
        "group": [ all group messages ],
        "private": { "friend1": [...], "friend2": [...] }
    }
    """
    rows = get_history_rows_for_user(username)
    group = []
    private = {}

    for sender, receiver, message, timestamp in rows:
        if receiver is None:
            # → Group message (public)
            group.append({"from": sender, "message": message, "time": timestamp})
        else:
            # → Private message (one-to-one)
            other = receiver if sender == username else sender
            if other not in private:
                private[other] = []
            private[other].append({"from": sender, "text": message, "time": timestamp})

    return {"group": group, "private": private}


# ==============================================================
# 🌍 GLOBAL VARIABLES
# ==============================================================

connected_clients = []     # List of all connected clients [{ "websocket": ws, "username": name }]
sessions = {}              # Active login sessions { session_id : username }
USER_FILE = "users.json"   # Stores user credentials (username → password)


# ==============================================================
# 👥 LOAD EXISTING USER DATA
# ==============================================================

if os.path.exists(USER_FILE):
    # Load users from file if exists
    with open(USER_FILE, "r") as f:
        users = json.load(f)
else:
    # Create a default admin user if file not found
    users = {"admin": "admin123"}
    with open(USER_FILE, "w") as f:
        json.dump(users, f)


# ==============================================================
# 🧠 HELPER FUNCTIONS FOR MESSAGING
# ==============================================================

async def send_online_users():
    """Sends list of currently online users to everyone."""
    usernames = [c["username"] for c in connected_clients]
    packet = json.dumps({"type": "userlist", "users": usernames})

    for c in connected_clients:
        try:
            await c["websocket"].send(packet)
        except:
            pass


async def broadcast(message):
    """Broadcasts a message to all connected clients (group chat)."""
    disconnected = []

    for client in connected_clients:
        try:
            await client["websocket"].send(message)
        except:
            disconnected.append(client)  # mark disconnected clients

    # Remove disconnected ones
    for d in disconnected:
        try:
            connected_clients.remove(d)
        except ValueError:
            pass


async def send_private(to_username, message):
    """Sends a private message to one user only."""
    for client in connected_clients:
        if client["username"] == to_username:
            try:
                await client["websocket"].send(message)
            except:
                pass


# ==============================================================
# 💬 WEBSOCKET HANDLER (Handles real-time messages)
# ==============================================================

async def handle_client(websocket, path=None):
    """Handles one client’s connection, messages, and disconnection."""
    username = "Guest"

    try:
        # 🟢 Step 1: Receive username when client connects
        data = await websocket.recv()
        info = json.loads(data)
        username = info.get("username", "Guest")

        # 🟢 Step 2: Add client to connected list
        connected_clients.append({"websocket": websocket, "username": username})
        print(f"✅ {username} connected")

        # 🟢 Step 3: Send old chat history to the new user
        try:
            history_messages = build_history_payload(username)
            await websocket.send(json.dumps({"type": "history", "messages": history_messages}))
        except Exception as e:
            print("⚠️ Failed to send history:", e)

        # 🟢 Step 4: Notify everyone that this user joined
        await send_online_users()
        await broadcast(json.dumps({"type": "system", "message": f"⚡ {username} joined the chat"}))

        # 🟢 Step 5: Wait for incoming messages continuously
        async for message in websocket:
            parsed = json.loads(message)

            # ----------------- Typing indicator -----------------
            if parsed.get("type") in ["typing", "typing_end"]:
                target = parsed.get("to")
                if target:
                    await send_private(target, message)  # private typing
                else:
                    await broadcast(message)             # group typing
                continue

            # ----------------- Private chat -----------------
            if parsed.get("type") == "private":
                timestamp = datetime.now().strftime("%I:%M %p")
                target = parsed.get("to")
                msg_text = parsed.get("message")

                # Save in database
                try:
                    save_message_to_db(username, target, msg_text, timestamp)
                except Exception as e:
                    print("⚠️ DB save private failed:", e)

                # Send to receiver
                await send_private(target, json.dumps({
                    "type": "private",
                    "from": username,
                    "message": msg_text,
                    "time": timestamp
                }))

                # Also send back to sender (so their chat window updates)
                try:
                    await websocket.send(json.dumps({
                        "type": "private",
                        "from": username,
                        "message": msg_text,
                        "time": timestamp
                    }))
                except:
                    pass
                continue

            # ----------------- Group chat -----------------
            timestamp = datetime.now().strftime("%I:%M %p")
            msg_text = parsed.get("message")

            # Save to DB
            try:
                save_message_to_db(username, None, msg_text, timestamp)
            except Exception as e:
                print("⚠️ DB save group failed:", e)

            # Broadcast to everyone
            await broadcast(json.dumps({
                "type": "group",
                "from": username,
                "message": msg_text,
                "time": timestamp
            }))

    except websockets.exceptions.ConnectionClosed:
        # 🔴 Client disconnected
        print(f"❌ {username} disconnected")

    finally:
        # Remove user from connected list
        for c in list(connected_clients):
            if c["websocket"] == websocket:
                try:
                    connected_clients.remove(c)
                except ValueError:
                    pass

        # Notify others that the user left
        await broadcast(json.dumps({"type": "system", "message": f"⚡ {username} left the chat"}))
        await send_online_users()
        print(f"⚠️ Removed {username}")


# ==============================================================
# 🌐 NETWORK HELPERS
# ==============================================================

def get_lan_ip():
    """Returns your local network IP (used so others on Wi-Fi can join)."""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))  # Connects temporarily to Google DNS
        ip = s.getsockname()[0]
    except:
        ip = "127.0.0.1"  # fallback (localhost)
    finally:
        s.close()
    return ip


# ==============================================================
# 📄 CUSTOM HTTP HANDLER
# ==============================================================

class CustomHandler(SimpleHTTPRequestHandler):
    """Handles login/register requests and serves static HTML/CSS/JS files."""

    # ----------------- Handle GET Requests -----------------
    def do_GET(self):
        # Redirect base URL to login page
        if self.path == "/":
            self.path = "/login.html"

        # Protect chat.html → only accessible if logged in
        elif self.path == "/chat.html":
            if not self.is_logged_in():
                self.send_response(302)
                self.send_header("Location", "/login.html")
                self.end_headers()
                return

        # Return logged-in username (for frontend)
        elif self.path == "/get_username":
            self.handle_get_username()
            return

        # Return chat history for this user
        elif self.path == "/get_chat_history":
            self.handle_get_chat_history()
            return

        # For all other files (HTML, CSS, JS)
        return super().do_GET()

    # ----------------- Handle POST Requests -----------------
    def do_POST(self):
        """Handles form submissions for login and register."""
        length = int(self.headers['Content-Length'])
        data = self.rfile.read(length).decode()
        form = parse_qs(data)

        # ---------- LOGIN ----------
        if self.path == "/login":
            username = form.get("username", [""])[0]
            password = form.get("password", [""])[0]

            if username in users and users[username] == password:
                # ✅ Valid login → create session
                session_id = str(uuid.uuid4())
                sessions[session_id] = username

                # Redirect to chat page + set cookie
                self.send_response(302)
                self.send_header("Location", "/chat.html")
                self.send_header("Set-Cookie", f"session_id={session_id}; Path=/")
                self.end_headers()
            else:
                # ❌ Invalid → back to login
                self.send_response(302)
                self.send_header("Location", "/login.html")
                self.end_headers()

        # ---------- REGISTER ----------
        elif self.path == "/register":
            username = form.get("username", [""])[0]
            password = form.get("password", [""])[0]

            if username in users:
                # User already exists
                self.send_response(302)
                self.send_header("Location", "/register.html")
                self.end_headers()
            else:
                # Create new user and save to file
                users[username] = password
                with open(USER_FILE, "w") as f:
                    json.dump(users, f)

                # Redirect to login
                self.send_response(302)
                self.send_header("Location", "/login.html")
                self.end_headers()

    # ----------------- Helper: Check login session -----------------
    def is_logged_in(self):
        """Checks if request has a valid session cookie."""
        if "Cookie" in self.headers:
            cookie = cookies.SimpleCookie(self.headers["Cookie"])
            session = cookie.get("session_id")
            return session and session.value in sessions
        return False

    # ----------------- Helper: Return username -----------------
    def handle_get_username(self):
        """Sends JSON containing username of current session."""
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()

        username = "Guest"
        if "Cookie" in self.headers:
            cookie = cookies.SimpleCookie(self.headers["Cookie"])
            session = cookie.get("session_id")
            if session and session.value in sessions:
                username = sessions[session.value]

        self.wfile.write(json.dumps({"username": username}).encode())

    # ----------------- Helper: Return chat history -----------------
    def handle_get_chat_history(self):
        """Sends JSON containing group + private message history."""
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()

        username = "Guest"
        if "Cookie" in self.headers:
            cookie = cookies.SimpleCookie(self.headers["Cookie"])
            session = cookie.get("session_id")
            if session and session.value in sessions:
                username = sessions[session.value]

        payload = build_group_private_structure(username)
        self.wfile.write(json.dumps(payload).encode())


# ==============================================================
# 🚀 START SERVERS
# ==============================================================

def start_http_server(port=8000):
    """Starts the HTTP server (serves login/register/chat pages)."""
    os.chdir(os.path.dirname(os.path.abspath(__file__)))  # Set working directory
    server = HTTPServer(("", port), CustomHandler)
    print(f"🌐 Web App → http://{get_lan_ip()}:8000/")
    server.serve_forever()  # Runs until stopped manually


async def main():
    """Runs both HTTP and WebSocket servers together."""
    ip = get_lan_ip()
    ws_port = 8765

    # Run HTTP server in background thread
    Thread(target=start_http_server, daemon=True).start()
    print(f"🚀 WebSocket → ws://{ip}:{ws_port}")
    print("📱 Open this link on any device on the same Wi-Fi network")

    # Start WebSocket server
    async with websockets.serve(handle_client, "0.0.0.0", ws_port):
        await asyncio.Future()  # Keeps program running forever


# ==============================================================
# 🏁 START POINT
# ==============================================================

if __name__ == "__main__":
    asyncio.run(main())  # Start both servers
