"""Start the API:  python run.py        (Owner: Member 1)
The consumer is a SEPARATE process:  python -m live_score.consumer
Interactive docs (FastAPI makes them for free):  http://localhost:8000/docs
"""
import uvicorn

if __name__ == "__main__":
    uvicorn.run("live_score.main:app", host="0.0.0.0", port=8000)
