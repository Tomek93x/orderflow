# syntax=docker/dockerfile:1
# One image for every component; the command picks it: `orderflow serve <orders|inventory|payments|notifications|web>`.

# --- assets: Tailwind CSS (scans the templates) and htmx, no Node in the final image ---
FROM node:24-alpine AS assets
WORKDIR /build
COPY package.json ./
RUN npm install --no-audit --no-fund --loglevel=error
COPY src/orderflow/web ./src/orderflow/web
RUN npm run build

# --- build: install the package and its dependencies into a virtualenv ---
FROM python:3.13-slim AS build
ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1
RUN python -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH
WORKDIR /build
# Dependencies first, so a code change does not reinstall them (layer cache).
COPY pyproject.toml README.md ./
RUN mkdir -p src/orderflow && touch src/orderflow/__init__.py && pip install . && pip uninstall -y orderflow
COPY src ./src
COPY --from=assets /build/src/orderflow/web/static/app.css /build/src/orderflow/web/static/htmx.min.js ./src/orderflow/web/static/
RUN pip install --no-deps .

# --- runtime ---
FROM python:3.13-slim AS runtime
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH=/opt/venv/bin:$PATH
# Fixed numeric UID/GID: Kubernetes `runAsNonRoot` can verify it without /etc/passwd.
RUN groupadd --system --gid 10001 app \
    && useradd --system --uid 10001 --gid app --home-dir /app --shell /usr/sbin/nologin app
WORKDIR /app
COPY --from=build /opt/venv /opt/venv
USER 10001:10001
EXPOSE 8000 9100
HEALTHCHECK --interval=30s --timeout=3s --start-period=20s \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=2)"]
CMD ["orderflow", "serve", "web"]
