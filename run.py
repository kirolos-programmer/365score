"""Start the API:  python run.py        (Owner: Member 1)
The consumer is a SEPARATE process:  python -m live_score.consumer"""
import os

from live_score import create_app

app = create_app()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    # threaded=True is needed because the live stream (SSE) keeps connections open
    app.run(host="0.0.0.0", port=port, threaded=True, use_reloader=False)
