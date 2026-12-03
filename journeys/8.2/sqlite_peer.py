"""Loopback SQLite 3.40.1 WAL + external-content FTS5 comparator."""

import json
import sqlite3
import sys
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from contract import encode
from fixture import COUNT, EPOCH

SEARCH = """
SELECT logs.ts, logs.line
FROM postings JOIN logs ON logs.id = postings.rowid
WHERE postings MATCH ? AND logs.ts >= ? AND logs.ts < ?
  AND exact_fields(logs.line, ?, ?)
ORDER BY logs.ts, logs.id LIMIT ?
"""


def milliseconds(timestamp):
    return (datetime.fromisoformat(timestamp.replace("Z", "+00:00")) - EPOCH) // timedelta(milliseconds=1)


def exact_fields(line, service, request_id):
    fields = line.split()
    return service in fields and request_id in fields


def fts_quote(text):
    return '"' + text.replace('"', '""') + '"'


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def setup(self):
        super().setup()
        self.db = sqlite3.connect(self.server.database, timeout=2)
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.create_function("exact_fields", 3, exact_fields)

    def finish(self):
        try:
            super().finish()
        finally:
            self.db.close()

    def log_message(self, *_):
        pass

    def reply(self, status, data=b""):
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        if data:
            self.send_header("Content-Type", "application/x-ndjson")
        self.end_headers()
        if data:
            self.wfile.write(data)

    def do_POST(self):
        if self.path != "/ingest":
            self.reply(404)
            return
        length = int(self.headers["Content-Length"])
        batch = [json.loads(line) for line in self.rfile.read(length).splitlines()]
        with self.db:
            for row in batch:
                line = row["line"]
                result = self.db.execute("INSERT INTO logs(ts,line) VALUES (?,?)", (milliseconds(row["ts"]), line))
                self.db.execute("INSERT INTO postings(rowid,line) VALUES (?,?)", (result.lastrowid, line))
        if result.lastrowid == COUNT:
            result = self.db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            if result != (0, 0, 0):
                self.reply(500)
                return
        self.reply(204)

    def do_GET(self):
        url = urlsplit(self.path)
        if url.path == "/ready":
            self.reply(200)
            return
        if url.path != "/query/requests":
            self.reply(404)
            return
        params = parse_qs(url.query)
        service = "service=" + params["service"][0]
        request_id = "request_id=" + params["request_id"][0]
        match = f"{fts_quote(service)} AND {fts_quote(request_id)}"
        rows = self.db.execute(SEARCH, (match, milliseconds(params["start"][0]), milliseconds(params["end"][0]),
                                        service, request_id, int(params["limit"][0])))
        self.reply(200, encode(rows))


def serve(directory, port):
    if sqlite3.sqlite_version != "3.40.1":
        raise RuntimeError(f"expected bundled SQLite 3.40.1; got {sqlite3.sqlite_version}")
    database = directory / "logs.sqlite"
    with sqlite3.connect(database) as db:
        if db.execute("PRAGMA journal_mode=WAL").fetchone() != ("wal",):
            raise RuntimeError("SQLite did not enable WAL")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("CREATE TABLE logs(id INTEGER PRIMARY KEY, ts INTEGER, line TEXT)")
        db.execute("CREATE VIRTUAL TABLE postings USING fts5(line, content='logs', content_rowid='id')")
    db.close()
    with ThreadingHTTPServer(("127.0.0.1", port), Handler) as server:
        server.database = database
        server.serve_forever()


if __name__ == "__main__":
    serve(Path(sys.argv[1]), int(sys.argv[2]))
