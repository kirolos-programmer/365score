"""Smoke test: checks the REAL running API, route by route (like Postman does by hand: Lab 2).   (Owner: Member 5)

Start everything first (docker compose up -d --build), then:
    python scripts/smoke_test.py
It needs only Python (no extra packages). It prints OK / FAIL for every check and exits with code 1 if one failed.
"""
import json
import sys
import time
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000"
API = BASE + "/api/v1"
MATCH = int(time.time()) % 10_000_000 + 5_000_000      # a fresh id on every run
failed = 0


def call(method, path, body=None, raw=None):
    data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
    request = urllib.request.Request(API + path, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=10) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"null")


def check(name, ok, detail=""):
    global failed
    print(("OK    " if ok else "FAIL  ") + name + ("" if ok else f"   -> {detail}"))
    failed += 0 if ok else 1


def event(seq, type_, score, minute, **extra):
    e = {"event_id": f"smoke-{MATCH}-{seq}", "match_id": MATCH, "seq": seq, "type": type_, "score": score,
         "minute": minute}
    e.update(extra)
    return e


def wait_until(path, test, seconds=10):
    """The consumer applies events a moment after the 202: poll until the answer looks right."""
    end = time.time() + seconds
    while time.time() < end:
        status, body = call("GET", path)
        if status == 200 and test(body):
            return True, body
        time.sleep(0.3)
    return False, body


status, body = call("GET", "/health")
check("8  GET /health", status == 200 and body.get("status") == "ok", (status, body))

status, body = call("POST", "/matches", {"match_id": MATCH, "home_team": "Barcelona", "away_team": "Real Madrid",
                                         "start_time": "2025-02-01T20:00:00"})
check("1  POST /matches -> 201", status == 201 and body == {"status": "created", "match_id": MATCH}, (status, body))
status, body = call("POST", "/matches", {"match_id": MATCH, "home_team": "A", "away_team": "B",
                                         "start_time": "2025-02-01T20:00:00"})
check("1  POST /matches twice -> 409", status == 409 and body["code"] == "MATCH_ALREADY_EXISTS", (status, body))
status, body = call("POST", "/matches", raw=b"{oops")
check("1  bad JSON -> 400 INVALID_JSON", status == 400 and body["code"] == "INVALID_JSON", (status, body))

status, body = call("GET", f"/matches/{MATCH}")
check("3  GET /matches/{id} (SCHEDULED, 0-0)", status == 200 and body["status"] == "SCHEDULED" and body["score"] == "0-0",
      (status, body))
status, body = call("GET", "/matches/999999999999")
check("3  unknown match -> 404", status == 404 and body["code"] == "MATCH_NOT_FOUND", (status, body))
status, body = call("GET", "/matches?status=scheduled&limit=500")
check("2  GET /matches?status=scheduled", status == 200 and any(m["match_id"] == MATCH for m in body["matches"]),
      (status, str(body)[:200]))
status, body = call("GET", "/matches?limit=0")
check("2  limit=0 -> 400", status == 400 and body["code"] == "VALIDATION_ERROR", (status, body))

status, body = call("POST", "/events", event(1, "KICKOFF", "0-0", 0))
check("6  POST /events -> 202", status == 202 and body == {"status": "accepted"}, (status, body))
status, body = call("POST", "/events", event(9, "GOAL", "9-9", 5, team="middle", player="X"))
check("6  bad team -> 422 INVALID_TEAM", status == 422 and body["code"] == "INVALID_TEAM", (status, body))
status, body = call("POST", "/events", {"match_id": 999999999999, "score": "1-0", "minute": 1})
check("6  unknown match -> 404", status == 404 and body["code"] == "MATCH_NOT_FOUND", (status, body))

batch = [event(2, "GOAL", "1-0", 12, team="home", player="R. Silva"),
         event(3, "YELLOW_CARD", "1-0", 20, team="away", player="K. Torres"),
         event(3, "YELLOW_CARD", "1-0", 20, team="away", player="K. Torres"),          # a repeat: must count once
         event(4, "RED_CARD", "1-0", 30, team="away", player="K. Torres", reason="SECOND_YELLOW"),
         event(6, "GOAL", "2-0", 40, team="home", player="R. Silva"),
         event(5, "GOAL", "1-0", 35, team="home", player="late"),       # late (seq 5 < 6): no go back
         {"match_id": MATCH, "score": "bad", "minute": 1}]
status, body = call("POST", "/events/batch", {"events": batch})
check("7  POST /events/batch -> 202, one rejected", status == 202 and body["accepted"] == 6 and body["rejected"] == 1
      and body["errors"][0]["code"] == "INVALID_SCORE", (status, body))
status, body = call("POST", "/events/batch", {"events": [{}] * 5001})
check("7  5001 events -> 413", status == 413 and body["code"] == "BATCH_TOO_LARGE", (status, body))

ok, body = wait_until(f"/matches/{MATCH}", lambda b: b["score"] == "2-0")
check("consumer applied the events (score 2-0, newest seq wins)", ok, body)
check("3  status LIVE, minute 40", body["status"] == "LIVE" and body["minute"] == 40, body)
check("3  cards: away 1 yellow + 1 red from SECOND_YELLOW -> yellow 2, red 1 (repeat counted once)",
      body["cards"] == {"home": {"yellow": 0, "red": 0}, "away": {"yellow": 2, "red": 1}}, body["cards"])

status, body = call("GET", f"/matches/{MATCH}/score")
check("4  GET /score", status == 200 and set(body) == {"match_id", "home_team", "away_team", "score", "minute", "status"}
      and body["score"] == "2-0", (status, body))
status, body = call("GET", f"/matches/{MATCH}/events?after_seq=1&limit=100")
seqs = [e["seq"] for e in body.get("events", [])]
check("5  GET /events (ordered by seq, after_seq=1, no duplicates)", status == 200 and seqs == sorted(set(seqs))
      and seqs[0] == 2, (status, seqs))

status, body = call("POST", "/events", event(7, "FULL_TIME", "2-0", 90))
ok, body = wait_until(f"/matches/{MATCH}", lambda b: b["status"] == "FINISHED")
check("FULL_TIME -> FINISHED", ok, body)

status, body = call("GET", "/stats")
check("9  GET /stats", status == 200 and body["events_received"] >= 7 and "events_per_sec" in body, (status, body))

with urllib.request.urlopen(BASE + "/") as r:
    check("scoreboard page /", r.status == 200 and b"EventSource" in r.read(), "")

print("\nall checks passed" if not failed else f"\n{failed} check(s) FAILED")
sys.exit(1 if failed else 0)
