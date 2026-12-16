# Live Score API

Match results in real time (like the 365Scores app). Producers push **events** (kickoff, goals, cards,
half time, full time ...), the system applies them **in the right order**, and clients read the **live score**,
the match, and the **timeline**. The API follows the fixed contract in `live_score_api.md` (9 routes) and uses the
stack of the reference: **Kafka + Redis + PostgreSQL**. **Bonus:** a live scoreboard page and a live stream (SSE).

## How it works

```
producer ─► POST /events, /events/batch ─► validate ─► Kafka topic match_updates (key = match_id, 12 partitions)
                                                              │
                              consumer process (group score-consumer)
                                                              │  1. timeline events ─► PostgreSQL match_events
                                                              │  2. atomic apply (WATCH/MULTI) ─► Redis match:{id}
                                                              │  3. snapshot ~1/second ─► PostgreSQL matches
client ─► GET /matches/{id}/score ◄── Redis (falls back to PostgreSQL and refills Redis)
client ─► GET /matches, /matches/{id}, /matches/{id}/events ◄── Redis
scoreboard page ◄── GET /api/v1/stream (SSE) ◄── Redis channel match_updates ◄── consumer
```

| Part | Files | Routes |
|------|-------|--------|
| Base: settings, Redis layer, SQL, app | `config.py` `services.py` `utils.py` `pg.py` `cache.py` `__init__.py` | - |
| Matches | `matches.py` | 1, 2, 3, 8 |
| Ingest + Kafka producer | `ingest.py` `bus.py` | 6, 7 |
| Consumer + live score + timeline | `consumer.py` `scores.py` | 4, 5 |
| Stats + bonus | `stats.py` `live.py` `templates/dashboard.html` | 9 (+ `/`, `/api/v1/stream`) |

## The processing rules (`consumer.py`)

1. `score` + `minute` are replaced only if the event's `seq` is higher than `last_seq`. `status` does the same with
   its own `status_seq`. A late event never moves a match backwards.
2. A repeated `event_id` is ignored (Redis set `match:{id}:seen`), so cards are never counted twice.
3. Cards are counted from timeline events (not from `seq`): a late card is still counted.
4. A `RED_CARD` with reason `SECOND_YELLOW` adds one red **and** one more yellow.
5. `SCORE_UPDATE` only updates score and minute; it is not stored in the timeline.
6. Events without `seq` get one from their arrival order (Redis `INCR match:{id}:arrival`).
7. Every event is applied in ONE atomic Redis step (`WATCH` / `MULTI`), so the `seq` comparison and the write cannot race.
8. Kafka offsets are committed only after the batch is applied (at-least-once; rules 1-3 make a re-delivery harmless).

## Run it (Windows, needs Docker Desktop)

```powershell
docker compose up -d --wait          # Kafka, Redis, PostgreSQL (waits until they are ready)
python -m venv venv
venv\Scripts\Activate.ps1
pip install -r requirements.txt
python run.py                        # terminal 1: the API  -> http://localhost:8000
python -m live_score.consumer        # terminal 2: the consumer (it MUST run, or events stay in Kafka)
```

* Tests (no Docker needed, they use fake services): `python -m unittest discover -v`
* Load + correctness test: `python scripts/load_test.py --matches 50`
* Settings (environment variables): `PORT`, `KAFKA_BOOTSTRAP`, `REDIS_URL`, `DATABASE_URL` (defaults match docker-compose)
* Stop everything: `docker compose down` (add `-v` to delete the database too)

Quick try (PowerShell):

```powershell
$m = @{ match_id = 1001; home_team = "Barcelona"; away_team = "Real Madrid"; start_time = "2025-02-01T20:00:00" } | ConvertTo-Json
Invoke-RestMethod -Uri http://localhost:8000/api/v1/matches -Method Post -ContentType "application/json" -Body $m
```

## Notes

* `GET /health` answers 503 when Kafka, Redis or PostgreSQL is unreachable; routes that need a dead service answer 503 `UNAVAILABLE`.
* If Redis loses its data, reads fall back to PostgreSQL and refill Redis, and both processes refill everything at start.
* `GET /stats` counters live in Redis (`stats` hash), so the API and the consumer both feed them.
* Extra internal keys (not in the reference): `stats`, `stats:rx:{second}`, `match:{id}:arrival`, channel `match_updates`.
