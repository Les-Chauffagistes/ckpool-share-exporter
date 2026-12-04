# Squelette commun aux services Python (variante sans Prisma) : seuls le port et la liste
# des fichiers copiés changent d'un service à l'autre.
ARG PYTHON_VERSION=3.13

FROM python:${PYTHON_VERSION}-slim AS builder

WORKDIR /app

# Dépendances dans un venv : le runtime ne copie que lui, sans chemin dépendant de la version de Python
ENV VIRTUAL_ENV=/opt/venv \
    PATH=/opt/venv/bin:$PATH
# --without-pip : pip reste celui de l'image de base, le venv runtime n'embarque que les dépendances
RUN python -m venv --without-pip /opt/venv

# --only-binary :all: interdit toute compilation depuis un sdist : aucune toolchain (gcc, libpq-dev) n'est nécessaire.
# chauff-cmn vient de l'index privé, fourni via le build secret "pipindex" (jamais écrit dans une couche).
COPY requirements.txt .
RUN --mount=type=secret,id=pipindex \
    PIP_EXTRA_INDEX_URL="$(cat /run/secrets/pipindex 2>/dev/null || true)" \
    pip --python /opt/venv/bin/python install --no-cache-dir --require-hashes --only-binary :all: --trusted-host 172.16.0.1 -r requirements.txt


FROM python:${PYTHON_VERSION}-slim AS runtime

# PYTHONUNBUFFERED : sans TTY sous Docker, stdout serait bufferisé par blocs de 8 Kio et
# `docker logs` resterait muet plusieurs minutes.
# PYTHONPATH : le projet n'est pas un paquet installable (pas de [project] dans pyproject.toml),
# le code est lu depuis src/.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    VIRTUAL_ENV=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    PYTHONPATH=/app/src

# Aucun paquet système : asyncpg parle le protocole PostgreSQL directement (pas de libpq),
# et la sonde ci-dessous n'utilise pas curl.
RUN addgroup --system app \
    && adduser --system --ingroup app --home /home/app app \
    && install -d -o app -g app /app

WORKDIR /app

COPY --from=builder /opt/venv /opt/venv

# migrations/ reste dans l'image pour pouvoir les appliquer depuis le conteneur, sur un
# node qui n'a pas le dépôt.
COPY --chown=app:app src ./src
COPY --chown=app:app migrations ./migrations

USER app

EXPOSE 8080

# La sonde est un process Python neuf à chaque contrôle : sous un quota CPU que le
# worker sature (rattrapage d'un backlog), c'est lui qui rate son délai avant
# même de se connecter -- /health n'est alors jamais atteint, d'où l'absence de
# log côté serveur. D'où : interpréteur minimal (-S -E, socket seul, pas
# urllib/ssl), et une marge large avant de déclarer le conteneur unhealthy.
HEALTHCHECK --interval=30s --timeout=10s --start-period=120s --retries=5 \
    CMD ["python", "-S", "-E", "-c", "import socket; s = socket.create_connection(('127.0.0.1', 8080), 5); s.sendall(b'GET /health HTTP/1.0\\r\\n\\r\\n'); assert b' 200 ' in s.recv(32)"]

# Les secrets sont lus par la commande de la stack de déploiement (pas d'entrypoint ici).
# Forme exec : python est PID 1 et reçoit le SIGTERM de `docker stop`, que main.py
# transforme en arrêt propre.
CMD ["python", "-m", "ckpool_share_exporter"]
