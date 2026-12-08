# 使用国内可直连的镜像代理拉取官方 Python 3.12 镜像
ARG BASE_IMAGE=docker.m.daocloud.io/library/python:3.12-slim
FROM ${BASE_IMAGE}

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=UTC

WORKDIR /app

# 切换 Debian 软件源到阿里云国内镜像，大幅提速构建
RUN sed -i 's|deb.debian.org|mirrors.aliyun.com|g; s|security.debian.org|mirrors.aliyun.com|g' /etc/apt/sources.list.d/debian.sources 2>/dev/null || true \
    && apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    rsync \
    tzdata \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml ./
COPY src ./src

RUN pip install --no-cache-dir -i https://mirrors.aliyun.com/pypi/simple/ -e .

CMD ["python", "-m", "quant_hub.jobs.healthcheck"]
