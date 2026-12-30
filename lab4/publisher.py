"""Result receiver: atomically fences stale epochs before advancing the pointer."""

import argparse
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import uuid4

from kazoo.client import KazooClient
from kazoo.exceptions import BadVersionError, KazooException

from lab4.journal import Journal
from lab4.state import JobState, check_transaction, encode


class ResultReceiver:
    def __init__(self, state, journal, fencing):
        self.state = state
        self.journal = journal
        self.fencing = fencing

    def publish(self, payload):
        if (
            not isinstance(payload, dict)
            or payload.get("job_id") != self.state.root.rsplit("/", 1)[1]
        ):
            raise ValueError("Wrong job_id")
        epoch = payload["epoch"]
        if type(epoch) is not int or epoch < 1:
            raise ValueError("Invalid epoch")
        # ZooKeeper treats version -1 as an unconditional write.
        if self.fencing:
            token = payload["epoch_version"]
            pointer_version = payload["pointer_version"]
            if type(token) is not int or token != epoch:
                raise ValueError("Epoch and version must match")
            if type(pointer_version) is not int or pointer_version < 0:
                raise ValueError("Invalid pointer version")
        if not payload["coordinator"] or not payload["sha256"]:
            raise ValueError("Invalid coordinator or missing checksum")
        if (
            not isinstance(payload["pairs_path"], str)
            or f"/epoch-{epoch}/" not in payload["pairs_path"]
        ):
            raise ValueError("Output must be immutable per epoch")
        tx = self.state.zk.transaction()
        if self.fencing:
            tx.check(self.state.root + "/epoch", version=payload["epoch_version"])
        tx.set_data(
            self.state.root + "/pointer",
            encode(payload),
            version=payload["pointer_version"] if self.fencing else -1,
        )
        publication_id = uuid4().hex
        tx.create(self.state.root + "/publications/" + publication_id, encode(payload))
        try:
            results = check_transaction(tx.commit())
        except BadVersionError:
            self.journal.write(
                "publication_rejected",
                message="BadVersionError: устаревшая эпоха",
                epoch=payload["epoch"],
                coordinator=payload["coordinator"],
                error="BadVersionError",
            )
            raise
        stat = results[1 if self.fencing else 0]
        self.journal.write(
            "publication_accepted",
            message="записал результат",
            epoch=payload["epoch"],
            coordinator=payload["coordinator"],
            pointer_version=stat.version,
            publication_id=publication_id,
            pairs_path=payload["pairs_path"],
            sha256=payload["sha256"],
        )
        return {
            "accepted": True,
            "pointer_version": stat.version,
            "publication_id": publication_id,
        }


class Handler(BaseHTTPRequestHandler):
    receiver = None

    def log_message(self, *args):
        pass

    def reply(self, code, payload):
        body = json.dumps(payload, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health":
            self.reply(
                200,
                {
                    "ready": self.receiver.state.zk.connected,
                    "fencing": self.receiver.fencing,
                },
            )
        else:
            self.reply(404, {"error": "NotFound"})

    def do_POST(self):
        if self.path != "/publish":
            return self.reply(404, {"error": "NotFound"})
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size < 65536:
                raise ValueError("Invalid payload length")
            payload = json.loads(self.rfile.read(size))
            result = self.receiver.publish(payload)
        except BadVersionError:
            return self.reply(409, {"accepted": False, "error": "BadVersionError"})
        except (ValueError, KeyError, TypeError) as e:
            return self.reply(400, {"error": str(e)})
        except (KazooException, OSError) as e:
            self.receiver.journal.write("receiver_error", error=type(e).__name__)
            return self.reply(503, {"error": type(e).__name__})
        self.reply(200, result)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--job-id", required=True)
    p.add_argument("--port", type=int, default=18089)
    p.add_argument("--log", required=True)
    a = p.parse_args()
    zk = KazooClient(
        hosts=os.getenv("ZK_HOSTS", "127.0.0.1:12181,127.0.0.1:12182,127.0.0.1:12183"),
        timeout=10,
    )
    zk.start(timeout=20)
    state = JobState(zk, a.job_id)
    state.initialize()
    journal = Journal(a.log, "receiver")
    Handler.receiver = ResultReceiver(state, journal, os.getenv("FENCING", "0") == "1")
    server = ThreadingHTTPServer(("127.0.0.1", a.port), Handler)
    journal.write("receiver_ready", port=a.port, fencing=Handler.receiver.fencing)
    try:
        server.serve_forever()
    finally:
        server.server_close()
        zk.stop()
        zk.close()


if __name__ == "__main__":
    main()
