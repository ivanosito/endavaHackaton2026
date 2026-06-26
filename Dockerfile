FROM python:3.11-slim

# Install uv (Astral's fast Python package manager)
COPY --from=ghcr.io/astral-sh/uv:0.4.20 /uv /usr/local/bin/uv

WORKDIR /app

# Install deps first so the layer is cached across code changes
COPY pyproject.toml ./
RUN uv pip install --system --no-cache \
        fastapi==0.115.0 \
        "uvicorn[standard]==0.30.6" \
        websockets==13.0 \
        pyyaml==6.0.2 \
        python-dateutil==2.9.0 \
        pytz==2024.2 \
        pydantic==2.9.2 \
        pyarrow==17.0.0

COPY src ./src
COPY feeds ./feeds

ENV FEEDS_DIR=/app/feeds \
    SPEED=60 \
    AUTOSTART=true \
    CONTROL_API=enabled \
    PYTHONUNBUFFERED=1

EXPOSE 8000

CMD ["uvicorn", "src.main:app", "--host", "0.0.0.0", "--port", "8000"]
