FROM python:3.12-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

COPY pyproject.toml README.md ./
COPY ledger ./ledger
RUN pip install --no-cache-dir .
COPY scripts ./scripts

RUN useradd --create-home app
USER app

EXPOSE 8000
CMD ["sh", "-c", "ledger migrate && uvicorn ledger.api:app --host 0.0.0.0 --port 8000"]
