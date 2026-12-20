FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir uv

# 先拷贝依赖清单以利用 Docker 层缓存
COPY pyproject.toml README.md ./
RUN uv sync --no-dev --no-install-project

COPY backend ./backend
COPY frontend ./frontend
RUN uv sync --no-dev --no-install-project

EXPOSE 8000
ENV TASKPAL_HOST=0.0.0.0
CMD ["uv", "run", "taskpal"]
