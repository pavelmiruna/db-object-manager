import socket
import threading
import json
import sqlite3
import logging
import os
from datetime import datetime, timezone

HOST    = os.getenv("SERVER_HOST", "0.0.0.0")
PORT    = int(os.getenv("SERVER_PORT", 9000))
DB_PATH = os.getenv("DB_PATH", "objects.db")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [SERVER] %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("server")


# Baza de date

class Database:
    ALLOWED_FIELDS = {"name", "description", "value"}

    def __init__(self, path: str = DB_PATH):
        self.path = path
        self._init_schema()

    def _conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        return conn

    def _now(self) -> str:
        return datetime.now(timezone.utc).isoformat()

    def _init_schema(self):
        with self._conn() as c:
            c.execute("""
                CREATE TABLE IF NOT EXISTS objects (
                    key         TEXT PRIMARY KEY,
                    name        TEXT NOT NULL,
                    description TEXT DEFAULT '',
                    value       REAL DEFAULT 0.0,
                    updated_at  TEXT
                )
            """)
            count = c.execute("SELECT COUNT(*) FROM objects").fetchone()[0]
            if count == 0:
                now = self._now()
                seed = [
                    ("OBJ001", "Alpha",   "Primul obiect",     100.0, now),
                    ("OBJ002", "Beta",    "Al doilea obiect",  200.0, now),
                    ("OBJ003", "Gamma",   "Al treilea obiect", 300.0, now),
                    ("OBJ004", "Delta",   "Al patrulea obiect",400.0, now),
                    ("OBJ005", "Epsilon", "Al cincilea obiect",500.0, now),
                ]
                c.executemany(
                    "INSERT INTO objects(key, name, description, value, updated_at) VALUES(?,?,?,?,?)",
                    seed,
                )
                log.info("Baza de date initializata cu 5 obiecte.")

    def load_all(self) -> dict:
        with self._conn() as c:
            rows = c.execute("SELECT * FROM objects").fetchall()
            return {r["key"]: dict(r) for r in rows}

    def insert(self, key: str, fields: dict) -> bool:
        now = self._now()
        try:
            with self._conn() as c:
                c.execute(
                    "INSERT INTO objects(key, name, description, value, updated_at) VALUES(?,?,?,?,?)",
                    (
                        key,
                        fields.get("name", key),
                        fields.get("description", ""),
                        float(fields.get("value", 0.0)),
                        now,
                    ),
                )
            return True
        except sqlite3.IntegrityError:
            return False

    def update(self, key: str, fields: dict) -> bool:
        safe = {k: v for k, v in fields.items() if k in self.ALLOWED_FIELDS}
        if not safe:
            return False
        safe["updated_at"] = self._now()
        set_clause = ", ".join(f"{k}=?" for k in safe)
        with self._conn() as c:
            cur = c.execute(
                f"UPDATE objects SET {set_clause} WHERE key=?",
                [*safe.values(), key],
            )
            return cur.rowcount > 0

    def delete(self, key: str) -> bool:
        with self._conn() as c:
            cur = c.execute("DELETE FROM objects WHERE key=?", (key,))
            return cur.rowcount > 0


# Server

class Server:
    def __init__(self):
        self.db     = Database()
        self.lock   = threading.RLock()
        self.memory: dict[str, dict] = self.db.load_all()
        self.clients: dict[str, dict] = {}
        log.info(f"Incarcat {len(self.memory)} obiecte in memorie.")

    def _send(self, conn: socket.socket, msg: dict):
        try:
            conn.sendall((json.dumps(msg) + "\n").encode("utf-8"))
        except Exception as e:
            log.debug(f"_send eroare: {e}")

    def _notify_clients(self, to_notify: list, msg: dict):
        for conn in to_notify:
            self._send(conn, msg)

    def handle_client(self, conn: socket.socket, addr: tuple):
        addr_str = f"{addr[0]}:{addr[1]}"
        log.info(f"Client conectat: {addr_str}")
        with self.lock:
            self.clients[addr_str] = {"conn": conn, "selections": set()}

        buf = ""
        try:
            while True:
                data = conn.recv(4096)
                if not data:
                    break
                buf += data.decode("utf-8", errors="replace")
                while "\n" in buf:
                    line, buf = buf.split("\n", 1)
                    line = line.strip()
                    if line:
                        self._process(line, conn, addr_str)
        except Exception as e:
            log.warning(f"Eroare client {addr_str}: {e}")
        finally:
            with self.lock:
                self.clients.pop(addr_str, None)
            conn.close()
            log.info(f"Client deconectat: {addr_str}")

    def _process(self, raw: str, conn: socket.socket, addr_str: str):
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError:
            self._send(conn, {"status": "error", "message": "JSON invalid"})
            return

        cmd = str(msg.get("cmd", "")).lower()
        log.info(f"[{addr_str}] cmd={cmd!r}")

        dispatch = {
            "list":   self._cmd_list,
            "select": self._cmd_select,
            "insert": self._cmd_insert,
            "update": self._cmd_update,
            "delete": self._cmd_delete,
        }
        handler = dispatch.get(cmd)
        if handler:
            handler(msg, conn, addr_str)
        else:
            self._send(conn, {"status": "error", "message": f"Comanda necunoscuta: {cmd!r}"})

    def _cmd_list(self, msg: dict, conn: socket.socket, addr_str: str):
        with self.lock:
            objs = list(self.memory.values())
        self._send(conn, {"status": "ok", "objects": objs})

    def _cmd_select(self, msg: dict, conn: socket.socket, addr_str: str):
        with self.lock:
            key    = msg.get("key")
            range_ = msg.get("range")

            if key is not None:
                obj = self.memory.get(key)
                if obj is None:
                    self._send(conn, {"status": "error", "message": f"Obiectul {key!r} nu exista"})
                    return
                objects = [obj]
            elif range_ and len(range_) == 2:
                k_from, k_to = str(range_[0]), str(range_[1])
                objects = [v for k, v in sorted(self.memory.items()) if k_from <= k <= k_to]
            else:
                objects = list(self.memory.values())

            selected_keys = [o["key"] for o in objects]
            self.clients[addr_str]["selections"].update(selected_keys)
            log.info(f"[{addr_str}] selectii: {self.clients[addr_str]['selections']}")

        self._send(conn, {"status": "ok", "objects": objects})

    def _cmd_insert(self, msg: dict, conn: socket.socket, addr_str: str):
        key    = msg.get("key")
        fields = msg.get("fields", {})

        if not key:
            self._send(conn, {"status": "error", "message": "Campul 'key' lipseste"})
            return

        with self.lock:
            if key in self.memory:
                self._send(conn, {"status": "error", "message": f"Cheia {key!r} exista deja"})
                return

            ok = self.db.insert(key, fields)
            if not ok:
                self._send(conn, {"status": "error", "message": f"Inserare esuata pentru cheia {key!r}"})
                return

            new_obj = {
                "key":         key,
                "name":        fields.get("name", key),
                "description": fields.get("description", ""),
                "value":       float(fields.get("value", 0.0)),
                "updated_at":  datetime.now(timezone.utc).isoformat(),
            }
            self.memory[key] = new_obj

        self._send(conn, {"status": "ok", "object": new_obj})
        log.info(f"[{addr_str}] inserted {key!r}")

    def _cmd_update(self, msg: dict, conn: socket.socket, addr_str: str):
        key    = msg.get("key")
        fields = msg.get("fields", {})

        if not key:
            self._send(conn, {"status": "error", "message": "Campul 'key' lipseste"})
            return
        if not isinstance(fields, dict) or not fields:
            self._send(conn, {"status": "error", "message": "Campul 'fields' lipseste sau e gol"})
            return

        to_notify   = []
        updated_obj = None

        with self.lock:
            if key not in self.memory:
                self._send(conn, {"status": "error", "message": f"Obiectul {key!r} nu exista"})
                return

            ok = self.db.update(key, fields)
            if not ok:
                self._send(conn, {"status": "error", "message": "Actualizare DB esuata (campuri invalide?)"})
                return

            allowed = {"name", "description", "value"}
            for k, v in fields.items():
                if k in allowed:
                    self.memory[key][k] = v
            self.memory[key]["updated_at"] = datetime.now(timezone.utc).isoformat()
            updated_obj = dict(self.memory[key])

            to_notify = [
                info["conn"]
                for addr, info in self.clients.items()
                if key in info["selections"]
            ]

        self._send(conn, {"status": "ok", "object": updated_obj})
        self._notify_clients(to_notify, {"type": "notification", "event": "updated", "key": key, "object": updated_obj})
        log.info(f"[{addr_str}] updated {key!r}; notificat {len(to_notify)} client(i)")

    def _cmd_delete(self, msg: dict, conn: socket.socket, addr_str: str):
        key = msg.get("key")
        if not key:
            self._send(conn, {"status": "error", "message": "Campul 'key' lipseste"})
            return

        to_notify = []

        with self.lock:
            if key not in self.memory:
                self._send(conn, {"status": "error", "message": f"Obiectul {key!r} nu exista"})
                return

            to_notify = [
                info["conn"]
                for info in self.clients.values()
                if key in info["selections"]
            ]

            self.db.delete(key)
            del self.memory[key]

            for info in self.clients.values():
                info["selections"].discard(key)

        self._send(conn, {"status": "ok"})
        self._notify_clients(to_notify, {"type": "notification", "event": "deleted", "key": key})
        log.info(f"[{addr_str}] deleted {key!r}; notificat {len(to_notify)} client(i)")

    def run(self):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((HOST, PORT))
        srv.listen(50)
        log.info(f"Server pornit pe {HOST}:{PORT}")

        try:
            while True:
                conn, addr = srv.accept()
                t = threading.Thread(
                    target=self.handle_client,
                    args=(conn, addr),
                    daemon=True,
                    name=f"client-{addr[0]}:{addr[1]}",
                )
                t.start()
        except KeyboardInterrupt:
            log.info("Server oprit.")
        finally:
            srv.close()


if __name__ == "__main__":
    Server().run()