import sys, json, threading, base64
from http.server import BaseHTTPRequestHandler, HTTPServer
sys.path.insert(0, "src")
from jira_lakehouse.extract.client import JiraClient, JiraError

STATE = {"429s": 0, "hits": []}

class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def _send(self, code, body, headers=None):
        raw = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        STATE["hits"].append(self.path)
        auth = self.headers.get("Authorization", "")
        assert auth.startswith("Basic ")
        assert base64.b64decode(auth[6:]).decode() == "me@x.com:tok"

        if self.path.startswith("/rest/api/3/myself"):
            return self._send(200, {"timeZone": "Asia/Singapore"})
        if self.path.startswith("/flaky"):
            if STATE["429s"] < 2:
                STATE["429s"] += 1
                return self._send(429, {"e": 1},
                                  {"Retry-After": "0", "RateLimit-Reason": "jira-burst-based"})
            return self._send(200, {"ok": True})
        if self.path.startswith("/gone"):
            return self._send(410, {"errorMessages": ["removed"]})
        if self.path.startswith("/missing"):
            return self._send(404, {})
        if self.path.startswith("/forbidden"):
            return self._send(403, {})
        if self.path.startswith("/offset"):
            start = int(dict(p.split("=") for p in self.path.split("?")[1].split("&"))["startAt"])
            vals = [{"id": start + i} for i in range(3 if start < 6 else 1)]
            return self._send(200, {"values": vals, "startAt": start})
        if self.path.startswith("/arr"):
            start = int(dict(p.split("=") for p in self.path.split("?")[1].split("&"))["startAt"])
            return self._send(200, [{"accountId": f"a{start+i}"} for i in range(2 if start < 4 else 0)])
        return self._send(404, {})

    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(n) or b"{}")
        STATE["hits"].append(self.path)
        if self.path.startswith("/cursor"):
            tok = body.get("nextPageToken")
            if tok is None:
                return self._send(200, {"issues": [{"id": "1"}, {"id": "2"}], "nextPageToken": "t1"})
            if tok == "t1":
                return self._send(200, {"issues": [{"id": "3"}], "isLast": True})
        if self.path.startswith("/loop"):   # pathological: token never advances
            return self._send(200, {"issues": [{"id": "x"}], "nextPageToken": "same"})
        return self._send(404, {})

srv = HTTPServer(("127.0.0.1", 0), H)
threading.Thread(target=srv.serve_forever, daemon=True).start()
base = f"http://127.0.0.1:{srv.server_port}"

c = JiraClient(base, "me@x.com", "tok", requests_per_second=200, max_retries=4)

assert c.account_timezone == "Asia/Singapore"
print("auth + /myself + tz            OK")

assert c.get("/flaky") == {"ok": True} and STATE["429s"] == 2
print("429 retry w/ Retry-After       OK (2 retries then success)")

try:
    c.get("/gone"); raise AssertionError("should raise")
except JiraError as e:
    assert e.status == 410 and "search/jql" in e.body
print("410 -> actionable error        OK")

assert c.request("GET", "/missing", allow_status=(404,))[0] == 404
assert c.request("GET", "/forbidden", allow_status=(403,))[0] == 403
print("allow_status passthrough       OK")

rows = list(c.paginate_offset("/offset", page_size=3))
assert [r["id"] for r in rows] == [0,1,2,3,4,5,6], rows
print("offset pagination (values)     OK ->", [r["id"] for r in rows])

rows = list(c.paginate_offset("/arr", page_size=2, values_key=None))
assert [r["accountId"] for r in rows] == ["a0","a1","a2","a3"], rows
print("offset pagination (bare array) OK ->", [r["accountId"] for r in rows])

rows = list(c.paginate_token("/cursor", json_body={"jql": "x"}, values_key="issues", page_size=2))
assert [r["id"] for r in rows] == ["1","2","3"], rows
print("nextPageToken pagination       OK ->", [r["id"] for r in rows])

rows = list(c.paginate_token("/loop", json_body={}, values_key="issues", page_size=1))
assert len(rows) == 2, rows   # 1st page + the repeat that trips the guard
print("repeated-token loop guard      OK (stopped after", len(rows), "rows)")

print(f"\ntotal requests issued: {c.request_count}")
srv.shutdown()
