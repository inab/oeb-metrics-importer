FROM python:3.10-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# See .dockerignore: only source and requirements, never .env
WORKDIR /app
COPY requirements.txt .
RUN python3 -m pip install -r requirements.txt
COPY main.py utils.py ./

RUN useradd --uid 1000 --create-home importer
USER importer

# Database parameters are NOT in the image: pass them at run time with
#   docker run --env-file .env ...
ENTRYPOINT ["python3", "/app/main.py"]
CMD ["-l", "DEBUG"]
