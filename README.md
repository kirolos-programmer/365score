# Live Score API (365score)

A live-score backend built **only with what the course labs teach**: FastAPI (Lab 2), Docker + Compose (Lab 3-4),
PostgreSQL (Lab 5), Redis (Lab 7) and Redis from FastAPI (Lab 8). It implements the whole reference contract
(`live_score_api.md`, 9 routes) plus a live scoreboard page.

```
producer ─► POST /events, /events/batch ─► validate ─► Redis Stream "match_updates"
                                                              │  (consumer group "score-consumer")
                                                              ▼
                       consumer ─► apply the 3 rules (one atomic WATCH/MULTI step in Redis) ─► PostgreSQL
 app / browser ◄─ GET /score (Redis, falls back to PostgreSQL) ◄───┘       (match_events first, snapshots ~1/s)
                ◄─ GET /api/v1/stream (SSE, Redis Pub/Sub)  ──  http://localhost:8000  (scoreboard)
```

Queue: the reference names Kafka, but no lab teaches Kafka, so the queue is a **Redis Stream with a consumer group**
(Lab 7, "Streams and consumer groups"). The API only adds (`XADD`); the consumer reads (`XREADGROUP`) and
confirms (`XACK`) after the batch is applied, so a crash never loses an event.

## The 3 processing rules (consumer.py)
1. `score`+`minute` change only if the event's `seq` is higher than the last applied one; `status` has its own counter.
2. A repeated `event_id` is ignored (cards are never counted twice).
3. Cards are counted from timeline events, so a late card is still counted (`SECOND_YELLOW` = +1 yellow and +1 red).

## Who owns what
| Member | Files | Routes |
|---|---|---|
| 1 Base | `app.py` `main.py` `config.py` `services.py` `utils.py` `pg.py` `cache.py` `run.py` + test helpers | - |
| 2 Matches + Docker | `matches.py` `Dockerfile` `docker-compose.yml` | 1, 2, 3, 8 |
| 3 Ingest + queue | `bus.py` `ingest.py` | 6, 7 |
| 4 Consumer | `consumer.py` `scores.py` `scripts/load_test.py` | 4, 5 |
| 5 Stats + live page | `stats.py` `live.py` `templates/dashboard.html` `scripts/smoke_test.py` | 9 + bonus |

## Run (everything in Docker)
```
docker compose up -d --build        # postgres, redis, api, consumer
python scripts/smoke_test.py        # checks every route on the real server
```
Open http://localhost:8000 (scoreboard) and http://localhost:8000/docs (FastAPI docs).

## Run (development: only the databases in Docker)
```
docker compose up -d postgres redis
python -m venv venv
venv\Scripts\Activate.ps1          # Windows PowerShell   (Linux/Mac: source venv/bin/activate)
pip install -r requirements.txt
python run.py                      # terminal 1: the API
python -m live_score.consumer      # terminal 2: the consumer (activate venv there too)
```

## Tests
```
python -m unittest discover -v            # 64 tests, no Docker needed (fake Redis / PostgreSQL)
python scripts/smoke_test.py              # the real running system
python scripts/load_test.py --matches 50  # load + correctness: must end with "wrong: 0"
```
