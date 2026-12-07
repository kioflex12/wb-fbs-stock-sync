import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class MockWB(ThreadingHTTPServer):
    def __init__(self, port=0):
        super().__init__(("127.0.0.1", port), Handler)
        self.cards = [card(101, "0000000000001"), card(102, "0000000000002"),
                      card(103, "0000000000003"), card(104, "0000000000004")]
        self.inventory = {101: 1, 102: 9, 103: 18, 104: 33}
        self.warehouses = [{"id": 17, "deliveryType": 1}]
        self.requests = []
        self.put_hook = None
        self.read_hook = None

    @property
    def url(self):
        return f"http://127.0.0.1:{self.server_port}"


def card(key, *barcodes):
    return {"nmID": key + 100_000, "sizes": [{"chrtID": key, "skus": barcodes}]}


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body=None, headers=None):
        data = b"" if body is None else json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def get_body(self):
        size = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(size)) if size else None
        self.server.requests.append((self.command, self.path, body))
        return body

    def do_GET(self):
        self.get_body()
        if self.path == "/api/v1/seller-info":
            self.reply(200, {"sid": "synthetic-seller"})
        elif self.path == "/api/v3/warehouses":
            self.reply(200, self.server.warehouses)
        else:
            self.reply(404)

    def do_POST(self):
        data = self.get_body()
        if self.path == "/content/v2/get/cards/list":
            cursor = data["settings"]["cursor"]
            start = next((idx + 1 for idx, card_ in enumerate(self.server.cards)
                          if card_["nmID"] == cursor.get("nmID")), 0)
            cards = self.server.cards[start:start + cursor["limit"]]
            cursor = {"total": len(cards), "updatedAt": "2026-01-01T00:00:00Z",
                      "nmID": cards[-1]["nmID"] if cards else 0}
            self.reply(200, {"cards": cards, "cursor": cursor})
        elif self.path == "/api/v3/stocks/17":
            if self.server.read_hook and self.server.read_hook(self, data["chrtIds"]):
                return
            self.reply(200, {"stocks": [{"chrtId": key, "amount": self.server.inventory[key]}
                                       for key in data["chrtIds"] if key in self.server.inventory]})
        else:
            self.reply(404)

    def do_PUT(self):
        data = self.get_body()
        if self.path != "/api/v3/stocks/17":
            self.reply(404)
            return
        positions = data.get("stocks", [])
        if not 1 <= len(positions) <= 1000 or any(
            set(item) != {"chrtId", "amount"} or type(item["amount"]) is not int
            for item in positions
        ):
            self.reply(400, {"code": "IncorrectRequestBody"})
            return
        if self.server.put_hook and self.server.put_hook(self, positions):
            return
        self.server.inventory.update((item["chrtId"], item["amount"]) for item in positions)
        self.reply(204)

    def log_message(self, *_):
        pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8791)
    with MockWB(parser.parse_args().port) as server:
        print(server.url, flush=True)
        server.serve_forever()
