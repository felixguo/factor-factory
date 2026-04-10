# Dockerfile - 线上业务镜像
# 基于基础镜像，打包业务代码
# 构建命令（从项目根目录执行）：
#   docker build -f docker/Dockerfile -t 10.0.1.100:5000/factor-factory:0.0.1 .

FROM 10.0.1.100:5000/factor-factory-base:latest

WORKDIR /app

COPY registry/ ./registry/
COPY executor/ ./executor/
COPY serve/ ./serve/
COPY scheduler/ ./scheduler/
COPY factors/ ./factors/
COPY config/ ./config/
COPY main.py .

RUN mkdir -p /app/data /app/logs

ENV PYTHONPATH=/app
ENV PYTHONUNBUFFERED=1

HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:8000/api/factors || exit 1

EXPOSE 8000

CMD ["python", "main.py"]
