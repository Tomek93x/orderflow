from fastapi import FastAPI

from orderflow.web.settings import WebSettings


def create_app(settings: WebSettings) -> FastAPI:
    raise NotImplementedError
