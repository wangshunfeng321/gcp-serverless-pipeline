# 使用轻量级 Python 3.12 官方镜像
FROM python:3.12-slim

WORKDIR /app

# 禁用 .pyc 缓存并让日志实时刷新到 Cloud Logging
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# 分层缓存：先装依赖，改业务代码时 Cloud Build 可秒级复用镜像层
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 拷贝应用代码与静态看板（.env 与 .git 已被 .dockerignore 排除）
COPY . .

# Cloud Run 无服务器容器契约：
# 1. 平台会在运行时通过环境变量 $PORT 注入监听端口（默认 8080），必须绑定 0.0.0.0
# 2. HTTPS 证书与 TLS 终结由 Google 全球负载均衡边缘自动接管，容器内无需配置 Caddy/Nginx
CMD ["sh", "-c", "uvicorn main:app --host 0.0.0.0 --port ${PORT:-8080}"]
