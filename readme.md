# Asynchronous LLM Inference Platform in Go & AWS

A high-throughput, cloud-native asynchronous Large Language Model (LLM) inference engine built with **Go (Golang)**, **AWS SQS FIFO**, **AWS Bedrock**, and **Amazon DynamoDB**.

Designed to handle heavy AI inference workloads by decoupling client HTTP request cycles from long-running foundation model invocations using non-blocking API patterns, worker pools, long-polling, and persistent state machines.

---

## Core Design Principles & Key Features

* **Asynchronous Non-Blocking Engine:** Clients receive an immediate `202 Accepted` acknowledgement with a `job_id` and poll endpoint, preventing HTTP timeouts on long-running LLM completions.
* **Strict Message Ordering & Deduplication:** AWS SQS FIFO queue with `MessageGroupId` and content/ID-based deduplication ensures single-instance execution per request.
* **Controlled Concurrency & Cost Optimization:** Managed Go worker pool with `goroutines`, channels, and long polling (`WaitTimeSeconds: 20`) minimizes API polling overhead and stays within AWS Free Tier thresholds.
* **Persistent Lifecycle State Tracking:** DynamoDB maintains job states (`PENDING` $\rightarrow$ `PROCESSING` $\rightarrow$ `COMPLETED` / `RETRYING` $\rightarrow$ `FAILED`) using expression attribute aliasing (`#resp`, `#s`) to manage database keywords safely.
* **Retries & Dead-Letter Queue:** Failed jobs are redelivered by SQS (visibility timeout) and tracked via `ApproximateReceiveCount`. After 3 attempts the job is marked `FAILED` and SQS moves the message to a FIFO DLQ. Malformed payloads are dead-lettered too.
* **Real Bedrock Inference:** Uses the Bedrock Converse API (default model `us.amazon.nova-micro-v1:0`), honouring per-job `model_id`, `max_tokens` and `temperature`.
* **Parallel FIFO Groups:** Each job uses its own `MessageGroupId` (the `job_id`), so workers process jobs concurrently and a failing job never blocks others.
* **Graceful Worker Shutdown:** Intercepts `SIGINT`/`SIGTERM` OS signals via `sync.WaitGroup` to allow active Bedrock jobs to complete before shutting down worker processes.

---

## Technology Stack

| Layer | Technology | Key Details |
| :--- | :--- | :--- |
| **Language & Runtime** | Go 1.25+ | Standard `goroutines`, channels, `sync.WaitGroup` |
| **API Framework** | Gin Web Framework | High-performance routing & JSON binding |
| **Message Broker** | AWS SQS (FIFO) | Ordered message execution & backpressure isolation |
| **Persistence Layer** | Amazon DynamoDB | `PAY_PER_REQUEST` billing with lifecycle tracking |
| **AI Inference Engine** | Amazon Bedrock | Foundation model execution |
| **Cloud SDK** | AWS SDK for Go v2 | Modular, high-performance Go SDK |

---

## Directory Structure

```text
aws-go-rag-platform/
├── cmd/
│   ├── api/          # REST API HTTP Gateway (Gin)
│   │   └── main.go
│   ├── producer/     # Standalone sample job publisher
│   │   └── main.go
│   └── worker/       # Asynchronous Worker Pool Consumer
│       └── main.go
├── internal/
│   ├── queue/        # Job schema, SQS polling logic & worker pool
│   │   ├── job.go
│   │   └── worker.go
│   └── store/        # DynamoDB persistence layer & state updates
│       └── dynamo.go
├── Dockerfile
├── docker-compose.yml
├── architecture.md
├── go.mod
├── go.sum
└── README.md

```

## Getting Started with Docker

### Prerequisites

* [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed.
* Provisioned SQS FIFO queue and DynamoDB table in AWS.

### Provision AWS Resources (CLI)

```text
# 1. Create the dead-letter queue (must be FIFO)
aws sqs create-queue \
  --queue-name rag-jobs-dlq.fifo \
  --attributes FifoQueue=true \
  --region us-east-1

# 2. Create the main FIFO queue with a redrive policy (maxReceiveCount must match maxAttempts=3 in worker.go)
# Replace <YOUR_ACCOUNT_ID> with your AWS account ID
aws sqs create-queue \
  --queue-name rag-jobs.fifo \
  --region us-east-1 \
  --attributes '{
    "FifoQueue":"true",
    "ContentBasedDeduplication":"true",
    "VisibilityTimeout":"60",
    "RedrivePolicy":"{\"deadLetterTargetArn\":\"arn:aws:sqs:us-east-1:<YOUR_ACCOUNT_ID>:rag-jobs-dlq.fifo\",\"maxReceiveCount\":\"3\"}"
  }'

# Create DynamoDB State Table
aws dynamodb create-table \
  --table-name rag-jobs \
  --attribute-definitions AttributeName=job_id,AttributeType=S \
  --key-schema AttributeName=job_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST \
  --region us-east-1
```

### 1. Configure Environment Variables

Create a `.env` file in the repository root:

```env
SQS_QUEUE_URL=https://sqs.us-east-1.amazonaws.com/<YOUR_ACCOUNT_ID>/rag-jobs.fifo
AWS_REGION=us-east-1
AWS_PROFILE=default
# Optional
BEDROCK_MODEL_ID=us.amazon.nova-micro-v1:0
MOCK_BEDROCK=false   # true = skip Bedrock and return a stub (offline testing)

```
> Bedrock model access for Nova Micro must be enabled in your AWS account (us-east-1).
> The `go run` options export variables manually, e.g. `export SQS_QUEUE_URL=...` (`.env` is read only by Docker Compose).

### Option A: Launch Containers (API on port 8081)

```text
docker compose up --build
```
## Option B: Start Services (API on port 8080 by default; set `PORT` to change)

### Start the worker engine (Terminal 1):

```text
go run cmd/worker/main.go
```
### Start the REST API server (Terminal 2):

```text
 go run cmd/api/main.go
 ```
### API Reference
### 1. Submit Inference Request

POST /jobs — Submits a prompt for asynchronous LLM processing.
### Request Body
```text

{
  "user_id": "usr-101",
  "prompt": "Explain Go concurrency models in 2 sentences."
}
```
### Response (202 Accepted)
```text

{
  "created_at": "2026-10-04T13:37:25Z",
  "job_id": "job-1791101245043374000",
  "poll_url": "/jobs/job-1791101245043374000",
  "status": "PENDING"
}
```
Example curl

```text
# use port 8080 when running with `go run`
curl -X POST http://localhost:8081/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "usr-101",
    "prompt": "Explain Go concurrency models in 2 sentences."
  }'
```
### 2. Poll Job Status & Retrieval

GET /jobs/:job_id — Polls execution status and retrieves Bedrock LLM completion output.
Response (200 OK - Processing Complete)
```text

{
  "job_id": "job-1791101245043374000",
  "user_id": "usr-101",
  "status": "COMPLETED",
  "prompt": "Explain Go concurrency models in 2 sentences.",
  "response": "Go handles concurrency using goroutines, which are lightweight threads managed by the Go runtime rather than the operating system. Goroutines communicate safely using channels, avoiding shared-memory lock contention through CSP principles.",
  "created_at": "2026-10-04T13:37:25Z",
  "updated_at": "2026-10-04T13:42:33Z"
}

```
Example curl
```text

curl -X GET http://localhost:8081/jobs/job-1791101245043374000
```