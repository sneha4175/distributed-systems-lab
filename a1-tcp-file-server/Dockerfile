# Minimal image for the TCP file server. Standard library only, so no pip install.
FROM python:3.12-slim

WORKDIR /app
COPY server/ ./server/

EXPOSE 65432

# Serve each connection from an isolated temp directory by default so the
# container's filesystem stays clean. Unset USE_TEMP_DIR to use /app instead.
ENV USE_TEMP_DIR=1

CMD ["python3", "server/server.py"]
