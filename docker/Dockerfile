FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER 65532:65532
WORKDIR /tmp
# v4 mounts only its reviewed worker.py, never a market dataset or credential.
ENTRYPOINT ["python", "-I", "-u", "/worker.py"]
