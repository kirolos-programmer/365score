"""Load + correctness test.  Start docker compose, the API (python run.py) and the consumer
(python -m live_score.consumer), then:

    python scripts/load_test.py --matches 50 --updates 200

What it does:
  1. creates N matches
  2. builds a full life for each one (kickoff, goals, cards, half time, ... full time + many SCORE_UPDATEs)
  3. MIXES the order of the events and repeats ~1% of them (late and duplicate events on purpose)
  4. sends everything with the batch route (500 per request, 4 threads)
  5. waits until the queue is empty and CHECKS every match against the result it calculated itself
Only the standard library is used.      (Owner: Member 4)
"""
import argparse
import json
import random
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

parser = argparse.ArgumentParser()
parser.add_argument("--host", default="http://localhost:8000")
parser.add_argument("--matches", type=int, default=20)
parser.add_argument("--updates", type=int, default=100, help="SCORE_UPDATE snapshots per match")
parser.add_argument("--first-id", type=int, default=random.randint(100_000, 900_000))
args = parser.parse_args()
BASE = args.host + "/api/v1"


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE + path, data=data, method=method, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req) as resp:
        return json.loads(resp.read())


def build_match(match_id):
    """Returns (events in the right order, the state we expect at the end)."""
    events, seq = [], 0
    home = away = 0
    cards = {"home": [0, 0], "away": [0, 0]}      # [yellow, red]

    def add(type_, minute, **extra):
        nonlocal seq
        seq += 1
        e = {"event_id": f"lt-{match_id}-{seq}", "match_id": match_id, "seq": seq, "type": type_,
             "minute": minute, "score": f"{home}-{away}"}
        e.update(extra)
        events.append(e)

    add("KICKOFF", 0)
    moments = sorted(random.sample(range(1, 90), 10))
    for minute in moments:
        if minute == 46:
            minute = 47
        kind = random.choice(["GOAL", "GOAL", "YELLOW_CARD", "YELLOW_CARD", "RED_CARD", "SCORE_UPDATE"])
        team = random.choice(["home", "away"])
        if kind == "GOAL":
            home, away = (home + 1, away) if team == "home" else (home, away + 1)
            add("GOAL", minute, team=team, player="Player " + str(random.randint(1, 11)))
        elif kind == "YELLOW_CARD":
            cards[team][0] += 1
            add(kind, minute, team=team, player="Player " + str(random.randint(1, 11)))
        elif kind == "RED_CARD":
            cards[team][1] += 1
            second = random.random() < 0.5
            if second:
                cards[team][0] += 1
            add(kind, minute, team=team, player="Player 5", reason="SECOND_YELLOW" if second else "STRAIGHT_RED")
        else:
            add("SCORE_UPDATE", minute)
        if minute >= 45 and not any(e["type"] == "HALF_TIME" for e in events):
            add("HALF_TIME", 45)
            add("SECOND_HALF", 46)
    if not any(e["type"] == "HALF_TIME" for e in events):
        add("HALF_TIME", 45)
        add("SECOND_HALF", 46)
    for i in range(args.updates):                       # lots of snapshots, like a real feed
        add("SCORE_UPDATE", 60 + i % 30)
        events[-1]["event_id"] = f"lt-{match_id}-{seq}"
    add("FULL_TIME", 90)
    expected = {"score": f"{home}-{away}", "minute": 90, "status": "FINISHED",
                "cards": {t: {"yellow": c[0], "red": c[1]} for t, c in cards.items()}}
    return events, expected


# ---- 1. create matches + 2. build their events
ids = list(range(args.first_id, args.first_id + args.matches))
for match_id in ids:
    call("POST", "/matches", {"match_id": match_id, "home_team": f"Home {match_id}", "away_team": f"Away {match_id}",
                              "start_time": "2025-02-01T20:00:00"})
all_events, expected = [], {}
for match_id in ids:
    events, expected[match_id] = build_match(match_id)
    all_events += events

# ---- 3. mix the order a little + repeat ~1% of the events
mixed = sorted(enumerate(all_events), key=lambda p: p[0] + random.randint(0, 40))
mixed = [e for _, e in mixed]
mixed += random.sample(all_events, max(1, len(all_events) // 100))
print(f"{len(ids)} matches, {len(mixed)} events (mixed order, ~1% repeated)")

# ---- 4. send
batches = [mixed[i:i + 500] for i in range(0, len(mixed), 500)]
start = time.time()
with ThreadPoolExecutor(4) as pool:
    answers = list(pool.map(lambda b: call("POST", "/events/batch", {"events": b}), batches))
accepted = sum(a["accepted"] for a in answers)
rejected = sum(a["rejected"] for a in answers)
sent = time.time() - start
print(f"accepted {accepted}, rejected {rejected} in {sent:.1f}s  ({accepted / sent:.0f} events/s)")

# ---- 5. wait until the consumer has everything: received == applied + duplicate + stale
deadline = time.time() + 120
while True:
    s = call("GET", "/stats")
    done = s["events_applied"] + s["events_duplicate"] + s["events_stale"]
    if done >= s["events_received"]:
        break
    if time.time() > deadline:
        raise SystemExit("the consumer is too slow or not running (python -m live_score.consumer)")
    time.sleep(0.2)
print(f"all applied after {time.time() - start:.1f}s")

wrong = 0
for match_id in ids:
    m = call("GET", f"/matches/{match_id}")
    got = {"score": m["score"], "minute": m["minute"], "status": m["status"], "cards": m["cards"]}
    if got != expected[match_id]:
        wrong += 1
        print("WRONG", match_id, got, "expected", expected[match_id])
print("matches checked:", len(ids), "| wrong:", wrong)
print("stats:", call("GET", "/stats"))
print("(stats count everything since the services started, not only this run)")
print("scoreboard: " + args.host + "/")
