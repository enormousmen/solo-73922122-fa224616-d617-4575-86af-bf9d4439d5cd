"""WSGI entry point."""

from app.serve import create_app

app = create_app()
