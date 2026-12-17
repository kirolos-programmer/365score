# (Owner: Member 2)
# One image for BOTH the API and the consumer (Lab 3-4: Dockerfile = FROM / WORKDIR / COPY / RUN / EXPOSE / CMD).
FROM python:3.12-slim

WORKDIR /app

# copy requirements first: Docker caches this layer, so a code change does not reinstall the packages
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

EXPOSE 8000

# the API. The consumer uses the same image with another command (see docker-compose.yml)
CMD ["uvicorn", "live_score.main:app", "--host", "0.0.0.0", "--port", "8000"]
