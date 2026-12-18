# Build context: repository root (needs extractor/)
ARG AIRFLOW_VERSION=3.4.1

FROM golang:1.27-alpine AS extractor
WORKDIR /src
COPY extractor/go.mod ./
RUN go mod download
COPY extractor/ .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ethcsv .

FROM apache/airflow:${AIRFLOW_VERSION}-python3.12

# docker CLI: tasks run spark-submit inside the Spark containers via `docker exec`,
# so the Spark driver always uses the Spark image's Python/Java (no version coupling).
COPY --from=docker:28-cli /usr/local/bin/docker /usr/local/bin/docker
# Extractor runs as a task inside Airflow and writes to the shared landing dir
COPY --from=extractor /out/ethcsv /usr/local/bin/ethcsv
