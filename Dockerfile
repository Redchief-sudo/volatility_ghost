FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
RUN useradd --create-home --uid 10001 vghost
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --chown=vghost:vghost . .
RUN mkdir -p state logs && chown -R vghost:vghost state logs
USER vghost

# /health returns 503 when the book is stale or the kill switch is engaged.
HEALTHCHECK --interval=30s --timeout=5s --start-period=120s --retries=3 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8787/health', timeout=4).status == 200 else 1)"

STOPSIGNAL SIGTERM
CMD ["python", "-m", "scripts.run_paper", "--config", "config/settings.yaml"]
