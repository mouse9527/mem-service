# Mem0 REST server, pinned: mem0ai/mem0 commit f93aba4 (server/) + PyPI mem0ai==2.2.1, hash-locked dependencies.
# Source is fetched by full commit SHA (git verifies the object id), not a tarball URL.
FROM python:3.12-slim AS src
ARG MEM0_COMMIT=f93aba4b53241ccd9db32903cd19d1ff7f0066f0
RUN apt-get update && apt-get install -y --no-install-recommends git ca-certificates && rm -rf /var/lib/apt/lists/*
RUN git init -q /src && cd /src \
 && git fetch -q --depth 1 https://github.com/mem0ai/mem0.git "${MEM0_COMMIT}" \
 && git checkout -q FETCH_HEAD \
 && test "$(git rev-parse HEAD)" = "${MEM0_COMMIT}" \
 && mkdir /app && cp -a server/. /app/ \
 && rm -rf /app/dashboard /app/.env.example /app/docker-compose.yaml /app/dev.Dockerfile /app/Dockerfile \
 && echo "${MEM0_COMMIT}" > /app/MEM0_COMMIT

FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends tini && rm -rf /var/lib/apt/lists/*
COPY requirements.lock /tmp/requirements.lock
RUN pip install --no-cache-dir --require-hashes -r /tmp/requirements.lock && rm /tmp/requirements.lock \
 && python -c "import importlib.metadata as m; v = m.version('mem0ai'); assert v == '2.2.1', v; print('mem0ai', v)"
COPY --from=src /app /app
RUN useradd -u 10001 -M -d /tmp -s /usr/sbin/nologin app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 HOME=/tmp MEM0_DIR=/tmp/.mem0 MEM0_TELEMETRY=false
WORKDIR /app
USER 10001
EXPOSE 8000
ENTRYPOINT ["/usr/bin/tini", "--"]
# no --reload (the upstream Dockerfile's dev default)
CMD ["sh", "-c", "alembic upgrade head && exec uvicorn main:app --host 0.0.0.0 --port 8000 --no-access-log"]
