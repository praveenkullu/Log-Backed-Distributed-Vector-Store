# Build from the repository root: docker build -f sidecar/Dockerfile .
# (the image needs proto/gen/python as well as sidecar/).
FROM python:3.12-slim AS build
RUN apt-get update && apt-get install -y --no-install-recommends build-essential \
    && rm -rf /var/lib/apt/lists/*
COPY sidecar/requirements.txt /tmp/requirements.txt
RUN pip wheel --no-cache-dir --wheel-dir /wheels -r /tmp/requirements.txt

FROM python:3.12-slim
COPY --from=build /wheels /wheels
RUN pip install --no-cache-dir /wheels/* && rm -rf /wheels
WORKDIR /app
COPY proto/gen/python proto/gen/python
COPY sidecar/store.py sidecar/server.py sidecar/
EXPOSE 50100
ENTRYPOINT ["python", "sidecar/server.py"]
CMD ["--port", "50100"]
