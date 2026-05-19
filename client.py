import socket
import threading
import json
import sys
import os
from datetime import datetime

DEFAULT_HOST = os.getenv("SERVER_HOST", "localhost")
DEFAULT_PORT = int(os.getenv("SERVER_PORT", 9000))


# Culori ANSI

class C:
    RESET   = "\033[0m"
    BOLD    = "\033[1m"
    RED     = "\033[91m"
    GREEN   = "\033[92m"
    YELLOW  = "\033[93m"
    CYAN    = "\033[96m"
    MAGENTA = "\033[95m"
    BLUE    = "\033[94m"
    DIM     = "\033[2m"

    @staticmethod
    def ok(s):    return f"{C.GREEN}{s}{C.RESET}"
    @staticmethod
    def err(s):   return f"{C.RED}{s}{C.RESET}"
    @staticmethod
    def info(s):  return f"{C.CYAN}{s}{C.RESET}"
    @staticmethod
    def warn(s):  return f"{C.YELLOW}{s}{C.RESET}"
    @staticmethod
    def notif(s): return f"{C.MAGENTA}{s}{C.RESET}"
    @staticmethod
    def head(s):  return f"{C.BOLD}{C.BLUE}{s}{C.RESET}"


# Formatare obiecte

def fmt_object(obj: dict) -> str:
    return (
        f"  {C.BOLD}{obj.get('key','?')}{C.RESET}"
        f"  name={C.info(obj.get('name',''))}"
        f"  value={C.warn(obj.get('value',''))}"
        f"  desc={C.DIM}{obj.get('description','')}{C.RESET}"
        f"  upd={C.DIM}{obj.get('updated_at','')}{C.RESET}"
    )

def fmt_objects(objects: list) -> str:
    if not objects:
        return C.warn("  (niciun obiect gasit)")
    lines = [f"  {C.head(f'--- {len(objects)} obiect(e) ---')}"]
    for o in objects:
        lines.append(fmt_object(o))
    return "\n".join(lines)

def ts() -> str:
    return C.DIM + datetime.now().strftime("%H:%M:%S") + C.RESET + " "


# Client

class Client:
    def __init__(self, host: str, port: int):
        self.host    = host
        self.port    = port
        self.sock    = None
        self.running = False
        self._lock   = threading.Lock()

    def connect(self):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.connect((self.host, self.port))
        self.running = True
        print(C.ok(f"Conectat la {self.host}:{self.port}"))

    def send(self, msg: dict):
        with self._lock:
            self.sock.sendall((json.dumps(msg) + "\n").encode("utf-8"))

    # Thread receptor - ruleaza in fundal si afiseaza mesajele primite de la server

    def _receiver(self):
        buf = ""
        try:
            while self.running:
                data = self.sock.recv(4096)
                if not data:
                    print(C.err("\nServerul a inchis conexiunea."))
                    self.running = False
                    break
                buf += data.decode("utf-8", errors="replace")
                while "\n" in buf:
                    line, buf = buf.split("\n", 1)
                    line = line.strip()
                    if line:
                        self._handle_message(line)
        except Exception as e:
            if self.running:
                print(C.err(f"\nEroare receptor: {e}"))
            self.running = False

    def _handle_message(self, raw: str):
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError:
            print(C.err(f"\nMesaj invalid de la server: {raw[:80]}"))
            return

        # Notificare asincrona

        if msg.get("type") == "notification":
            event = msg.get("event", "?")
            key   = msg.get("key", "?")
            print()
            if event == "updated":
                print(ts() + C.notif(f"NOTIFICARE [{key}] ACTUALIZAT:"))
                print(fmt_object(msg.get("object", {})))
            elif event == "deleted":
                print(ts() + C.notif(f"NOTIFICARE [{key}] STERS"))
            else:
                print(ts() + C.notif(f"NOTIFICARE event={event!r} key={key!r}"))
            print(">>> ", end="", flush=True)
            return

        # Raspuns la comanda

        status = msg.get("status", "?")
        if status == "ok":
            if "objects" in msg:
                print(fmt_objects(msg["objects"]))
            elif "object" in msg:
                print(C.ok("Obiect:"))
                print(fmt_object(msg["object"]))
            else:
                print(C.ok("Operatie reusita"))
        else:
            print(C.err(f"Eroare: {msg.get('message', 'necunoscuta')}"))

    # Parsare si trimitere comenzi

    def _parse_and_send(self, line: str):
        parts = line.strip().split()
        if not parts:
            return True
        cmd = parts[0].lower()

        if cmd == "list":
            self.send({"cmd": "list"})

        elif cmd == "select":
            if len(parts) == 1 or parts[1] == "*":
                self.send({"cmd": "select"})
            elif len(parts) == 2:
                self.send({"cmd": "select", "key": parts[1]})
            else:
                self.send({"cmd": "select", "range": [parts[1], parts[2]]})

        elif cmd == "insert":
            if len(parts) < 2:
                print(C.err("Utilizare: insert <KEY>"))
                return True
            key = parts[1]
            print(C.info(f"Creare obiect nou cu cheia '{key}':"))
            fields = {}
            for field in ("name", "description", "value"):
                try:
                    val = input(f"  {field}: ").strip()
                except EOFError:
                    break
                if val:
                    if field == "value":
                        try:
                            val = float(val)
                        except ValueError:
                            print(C.warn("  (value trebuie sa fie numar - ignorat)"))
                            continue
                    fields[field] = val
            self.send({"cmd": "insert", "key": key, "fields": fields})

        elif cmd == "update":
            if len(parts) < 2:
                print(C.err("Utilizare: update <KEY>"))
                return True
            key = parts[1]
            print(C.info(f"Actualizare obiect '{key}' - lasa gol pentru a pastra valoarea:"))
            fields = {}
            for field in ("name", "description", "value"):
                try:
                    val = input(f"  {field}: ").strip()
                except EOFError:
                    break
                if val:
                    if field == "value":
                        try:
                            val = float(val)
                        except ValueError:
                            print(C.warn("  (value trebuie sa fie numar - ignorat)"))
                            continue
                    fields[field] = val
            if not fields:
                print(C.warn("  Niciun camp modificat."))
            else:
                self.send({"cmd": "update", "key": key, "fields": fields})

        elif cmd == "delete":
            if len(parts) < 2:
                print(C.err("Utilizare: delete <KEY>"))
                return True
            key = parts[1]
            try:
                confirm = input(C.warn(f"  Confirmi stergerea obiectului '{key}'? [da/N] ")).strip().lower()
            except EOFError:
                confirm = ""
            if confirm in ("da", "d", "yes", "y"):
                self.send({"cmd": "delete", "key": key})
            else:
                print(C.info("  Stergere anulata."))

        elif cmd in ("quit", "exit", "q"):
            return False

        elif cmd == "help":
            self._print_help()

        else:
            print(C.err(f"Comanda necunoscuta: {cmd!r}"))

        return True

    def _print_help(self):
        print(f"""
  list                    - listeaza toate obiectele
  select <KEY>            - selecteaza un obiect
  select <KEY1> <KEY2>    - selecteaza un interval
  select *                - selecteaza toate
  insert <KEY>            - creeaza un obiect nou
  update <KEY>            - modifica un obiect
  delete <KEY>            - sterge un obiect
  help                    - afiseaza acest ajutor
  quit                    - deconectare
""")

    # Loop principal

    def run(self):
        print("Client - Gestiunea Obiectelor din Baza de Date")
        print("Tasteaza 'help' pentru lista de comenzi\n")

        rx = threading.Thread(target=self._receiver, daemon=True, name="receiver")
        rx.start()

        try:
            while self.running:
                try:
                    line = input(">>> ").strip()
                except (EOFError, KeyboardInterrupt):
                    break
                if not line:
                    continue
                if not self._parse_and_send(line):
                    break
        finally:
            self.running = False
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
                self.sock.close()
            except Exception:
                pass
            print("\nDeconectat.")


# Entry point

def main():
    host = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_HOST
    port = int(sys.argv[2]) if len(sys.argv) > 2 else DEFAULT_PORT

    client = Client(host, port)
    try:
        client.connect()
    except ConnectionRefusedError:
        print(C.err(f"Nu s-a putut conecta la {host}:{port}"))
        sys.exit(1)
    except Exception as e:
        print(C.err(f"Eroare la conectare: {e}"))
        sys.exit(1)

    client.run()


if __name__ == "__main__":
    main()