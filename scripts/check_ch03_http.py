"""Serve one lab Parquet file over loopback HTTP with ranged reads."""
import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import re
import threading

import duckdb

ROOT = Path(__file__).resolve().parents[1]

def run(path):
    path = path.resolve()
    length = path.stat().st_size
    requests = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def serve(self, head=False):
            if self.path != "/sales.parquet":
                self.send_error(404)
                return
            header = self.headers.get("Range")
            first, last = 0, length - 1
            if header:
                match = re.fullmatch(r"bytes=(\d*)-(\d*)", header)
                if not match or not any(match.groups()):
                    self.send_error(416)
                    return
                start, stop = match.groups()
                if not start:
                    first = max(0, length - int(stop))
                else:
                    first = int(start)
                    last = min(last, int(stop)) if stop else last
                if first > last or first >= length:
                    self.send_error(416)
                    return
            status = 206 if header else 200
            sent = 0 if head else last - first + 1
            requests.append((self.command, header, status, sent))
            self.send_response(status)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Length", str(last - first + 1))
            if header:
                self.send_header("Content-Range", f"bytes {first}-{last}/{length}")
            self.end_headers()
            if not head:
                with path.open("rb") as stream:
                    stream.seek(first)
                    self.wfile.write(stream.read(last-first+1))

        def do_HEAD(self):
            self.serve(head=True)

        def do_GET(self):
            self.serve()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{server.server_port}/sales.parquet"
    try:
        with duckdb.connect(":memory:") as con:
            con.execute("INSTALL httpfs; LOAD httpfs;")
            query = """
                SELECT COUNT(*), SUM(net_sales) FROM read_parquet(?)
                WHERE store_id = 'S01' AND sales_date >= DATE '2026-01-10'
                  AND sales_date < DATE '2026-01-12'
            """
            local = con.execute(query, [str(path)]).fetchone()
            remote = con.execute(query, [url]).fetchone()
            if remote != local:
                raise AssertionError(f"HTTP/local mismatch: {remote} / {local}")
            print("PASS HTTPFS", con.execute("""
                SELECT extension_version FROM duckdb_extensions() WHERE extension_name='httpfs'
            """).fetchone(), "matching result", remote)
        ranges = [r for r in requests if r[0] == "GET" and r[2] == 206]
        if not ranges:
            raise AssertionError("No successful ranged GET observed")
        print("PASS observed HTTP requests", requests, "file_size", length,
              "range_bytes", sum(r[3] for r in ranges))
    finally:
        server.shutdown()
        server.server_close()
        thread.join()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file", type=Path, default=ROOT / "data/ch03_lab/sales_zstd.parquet")
    run(parser.parse_args().file)
