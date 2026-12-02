FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
    && rm -f /tmp/requirements.txt \
    && groupadd --gid 10001 autoscaler \
    && useradd --uid 10001 --gid 0 --create-home --shell /bin/sh autoscaler \
    && mkdir -p /var/lib/autoscaler /var/log/autoscaler/worker_logs \
    && chown -R autoscaler:0 /app /var/lib/autoscaler /var/log/autoscaler \
    && chmod -R g+rwX /var/lib/autoscaler /var/log/autoscaler

COPY --chown=autoscaler:0 *.py /app/autoscaler/

USER autoscaler

CMD ["python", "-m", "autoscaler.main"]
