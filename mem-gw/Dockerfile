FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends tini && rm -rf /var/lib/apt/lists/*
COPY requirements.lock /tmp/requirements.lock
RUN pip install --no-cache-dir --require-hashes -r /tmp/requirements.lock && rm /tmp/requirements.lock
COPY mem_gw /app/mem_gw
RUN useradd -u 10001 -M -d /tmp -s /usr/sbin/nologin app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 HOME=/tmp
WORKDIR /app
USER 10001
EXPOSE 8080
# tini is PID 1 and forwards SIGTERM; mem-gw stops claiming, finishes in-flight deliveries and releases its leases
ENTRYPOINT ["/usr/bin/tini", "--", "python", "-m", "mem_gw"]
CMD ["serve"]
