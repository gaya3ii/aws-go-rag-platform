package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime"
	brtypes "github.com/aws/aws-sdk-go-v2/service/bedrockruntime/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/gaya3ii/aws-go-rag-platform/internal/store"
)

const (
	// Must match the maxReceiveCount in the queue's redrive policy.
	maxAttempts    = 3
	defaultModelID = "us.amazon.nova-micro-v1:0"
)

type WorkerPool struct {
	sqsClient     *sqs.Client
	bedrockClient *bedrockruntime.Client
	dynamoStore   *store.DynamoStore
	queueURL      string
	workerCount   int
	jobs          chan types.Message
	wg            sync.WaitGroup
}

func NewWorkerPool(
	sqsClient *sqs.Client,
	bedrockClient *bedrockruntime.Client,
	dynamoStore *store.DynamoStore,
	queueURL string,
	workerCount int,
) *WorkerPool {
	return &WorkerPool{
		sqsClient:     sqsClient,
		bedrockClient: bedrockClient,
		dynamoStore:   dynamoStore,
		queueURL:      queueURL,
		workerCount:   workerCount,
		jobs:          make(chan types.Message, workerCount*2),
	}
}

// Start launches the worker goroutines and begins long polling SQS.
func (w *WorkerPool) Start(ctx context.Context) {
	log.Printf("Starting worker pool with %d concurrent workers...", w.workerCount)

	// Launch worker goroutines
	for i := 1; i <= w.workerCount; i++ {
		w.wg.Add(1)
		go w.worker(ctx, i)
	}

	// Long poll SQS loop
	w.pollQueue(ctx)

	// Wait for active workers to shut down gracefully on context cancellation
	close(w.jobs)
	w.wg.Wait()
	log.Println("Worker pool stopped gracefully.")
}

func (w *WorkerPool) worker(ctx context.Context, workerID int) {
	defer w.wg.Done()

	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-w.jobs:
			if !ok {
				return
			}
			w.processMessage(ctx, workerID, msg)
		}
	}
}

func (w *WorkerPool) pollQueue(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
			output, err := w.sqsClient.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
				QueueUrl:            aws.String(w.queueURL),
				MaxNumberOfMessages: 10,
				MessageSystemAttributeNames: []types.MessageSystemAttributeName{
					types.MessageSystemAttributeNameApproximateReceiveCount,
				},
				WaitTimeSeconds: 20, // SQS Long Polling
			})
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("Error receiving SQS messages: %v", err)
				time.Sleep(2 * time.Second)
				continue
			}

			for _, msg := range output.Messages {
				select {
				case <-ctx.Done():
					return
				case w.jobs <- msg:
				}
			}
		}
	}
}

func (w *WorkerPool) processMessage(ctx context.Context, workerID int, msg types.Message) {
	if msg.Body == nil {
		return
	}

	attempt := 1
	if v, ok := msg.Attributes[string(types.MessageSystemAttributeNameApproximateReceiveCount)]; ok {
		if n, err := strconv.Atoi(v); err == nil {
			attempt = n
		}
	}

	var job InferenceJob
	if err := json.Unmarshal([]byte(*msg.Body), &job); err != nil {
		// Poison message: never delete; SQS redrives it to the DLQ after maxReceiveCount.
		log.Printf("[Worker %d] Malformed JSON payload (attempt %d): %v", workerID, attempt, err)
		return
	}

	// 1. Transition state to PROCESSING
	_ = w.dynamoStore.UpdateJobStatus(ctx, job.JobID, "PROCESSING", "", "")
	log.Printf("[Worker %d] Processing Job %s for User %s", workerID, job.JobID, job.UserID)

	// 2. Invoke Bedrock LLM (or mock for local testing)
	response, err := w.invokeBedrock(ctx, job)
	if err != nil {
		log.Printf("[Worker %d] Bedrock failed for Job %s (attempt %d/%d): %v", workerID, job.JobID, attempt, maxAttempts, err)
		if attempt >= maxAttempts {
			// Final attempt: record FAILED. Message is left undeleted so SQS moves it to the DLQ.
			_ = w.dynamoStore.UpdateJobStatus(ctx, job.JobID, "FAILED", "", err.Error())
		} else {
			_ = w.dynamoStore.UpdateJobStatus(ctx, job.JobID, "RETRYING", "", err.Error())
		}
		return // not deleted -> redelivered after the visibility timeout
	}

	// 3. Save output & update state to COMPLETED
	err = w.dynamoStore.UpdateJobStatus(ctx, job.JobID, "COMPLETED", response, "")
	if err != nil {
		log.Printf("[Worker %d] Failed to write status to DynamoDB for Job %s: %v", workerID, job.JobID, err)
		return
	}

	// 4. Delete message from SQS queue
	w.deleteMessage(ctx, msg.ReceiptHandle)
	log.Printf("[Worker %d] Job %s successfully processed and persisted!", workerID, job.JobID)
}

func (w *WorkerPool) invokeBedrock(ctx context.Context, job InferenceJob) (string, error) {
	// Set MOCK_BEDROCK=true to skip the real call for local testing.
	if os.Getenv("MOCK_BEDROCK") == "true" {
		return "Bedrock response generated for: " + job.Prompt, nil
	}

	modelID := job.ModelID
	if modelID == "" {
		modelID = os.Getenv("BEDROCK_MODEL_ID")
	}
	if modelID == "" {
		modelID = defaultModelID
	}

	inferenceCfg := &brtypes.InferenceConfiguration{}
	if job.MaxTokens > 0 {
		inferenceCfg.MaxTokens = aws.Int32(job.MaxTokens)
	} else {
		inferenceCfg.MaxTokens = aws.Int32(512)
	}
	if job.Temperature > 0 {
		inferenceCfg.Temperature = aws.Float32(job.Temperature)
	}

	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()

	out, err := w.bedrockClient.Converse(ctx, &bedrockruntime.ConverseInput{
		ModelId: aws.String(modelID),
		Messages: []brtypes.Message{{
			Role:    brtypes.ConversationRoleUser,
			Content: []brtypes.ContentBlock{&brtypes.ContentBlockMemberText{Value: job.Prompt}},
		}},
		InferenceConfig: inferenceCfg,
	})
	if err != nil {
		return "", fmt.Errorf("bedrock converse: %w", err)
	}

	msg, ok := out.Output.(*brtypes.ConverseOutputMemberMessage)
	if !ok {
		return "", fmt.Errorf("unexpected bedrock output type %T", out.Output)
	}
	var sb strings.Builder
	for _, block := range msg.Value.Content {
		if t, ok := block.(*brtypes.ContentBlockMemberText); ok {
			sb.WriteString(t.Value)
		}
	}
	return sb.String(), nil
}

func (w *WorkerPool) deleteMessage(ctx context.Context, receiptHandle *string) {
	_, _ = w.sqsClient.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(w.queueURL),
		ReceiptHandle: receiptHandle,
	})
}
