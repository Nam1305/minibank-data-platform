FROM python:3.12.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY server.py /app/
COPY static/ /app/static/
USER 65532:65532
EXPOSE 8090
CMD ["python", "/app/server.py", "--host", "0.0.0.0", "--port", "8090"]
