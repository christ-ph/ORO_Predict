FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && useradd --create-home --uid 10001 oro && mkdir -p /app/var/artifacts && chown -R oro:oro /app
COPY --chown=oro:oro oro ./oro
COPY --chown=oro:oro wsgi.py ./
USER oro
EXPOSE 8082
CMD ["gunicorn", "--bind", "0.0.0.0:8082", "--workers", "1", "--threads", "4", "--timeout", "60", "wsgi:app"]
