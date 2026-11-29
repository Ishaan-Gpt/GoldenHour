# One image for all five Golden Hour apps; the MODE env var picks the role.
# Condense build machines can't reach PyPI, so the only dependency (kafka-python, pure Python)
# is installed from the wheel in vendor/ with no network.
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY vendor/ /app/vendor/
RUN pip install --no-index --no-cache-dir /app/vendor/*.whl
COPY . /app
EXPOSE 8080
CMD ["python", "-u", "main.py"]
