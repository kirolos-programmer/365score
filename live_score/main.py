"""The ASGI app that uvicorn serves:   uvicorn live_score.main:app   (Owner: Member 1)"""
from .app import create_app

app = create_app()
