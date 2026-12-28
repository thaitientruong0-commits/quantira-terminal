FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends tzdata ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN useradd -m -u 1000 user
WORKDIR /app

COPY --chown=user:user server.py real_gex_engine.py index.html logo.svg logo.png feeds_config.example.json /app/

USER user
ENV PYTHONUNBUFFERED=1
ENV PORT=7860
EXPOSE 7860

CMD ["python", "-u", "server.py"]
