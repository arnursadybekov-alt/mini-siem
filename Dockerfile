FROM python:3.12-slim

WORKDIR /app

COPY wheelhouse/ /wheels/

RUN pip install --no-cache-dir --no-index --find-links=/wheels fastapi uvicorn aiokafka asyncpg pydantic \
    && rm -rf /wheels

COPY app/ .
