FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1

WORKDIR /srv/print-gateway
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY sample-data ./sample-data

# gateway: 8080（恢复页），printer: 8081（样例打印端）
EXPOSE 8080 8081

# 两个服务在 compose 里分别以不同命令启动：
#   gunicorn --bind 0.0.0.0:8080 app.gateway:app
#   gunicorn --bind 0.0.0.0:8081 app.printer:app
CMD ["gunicorn", "--bind", "0.0.0.0:8080", "--workers", "1", "--threads", "8", "--timeout", "120", "app.gateway:app"]
