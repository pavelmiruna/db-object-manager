FROM python:3.11-slim

WORKDIR /app

COPY server.py .

RUN mkdir -p /data

ENV SERVER_HOST=0.0.0.0
ENV SERVER_PORT=9000
ENV DB_PATH=/data/objects.db

EXPOSE 9000

CMD ["python", "-u", "server.py"]
