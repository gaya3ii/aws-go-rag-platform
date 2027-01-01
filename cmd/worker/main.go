package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/gaya3ii/aws-go-rag-platform/internal/queue"
	"github.com/gaya3ii/aws-go-rag-platform/internal/store"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion("us-east-1"))
	if err != nil {
		log.Fatalf("unable to load SDK config: %v", err)
	}

	sqsClient := sqs.NewFromConfig(cfg)
	bedrockClient := bedrockruntime.NewFromConfig(cfg)
	dynamoClient := dynamodb.NewFromConfig(cfg)

	dynamoStore := store.NewDynamoStore(dynamoClient, "rag-jobs")
	queueURL := os.Getenv("SQS_QUEUE_URL")
	if queueURL == "" {
		log.Fatal("SQS_QUEUE_URL environment variable is not set")
	}

	// 5 parameters matching queue.NewWorkerPool
	workerPool := queue.NewWorkerPool(sqsClient, bedrockClient, dynamoStore, queueURL, 3)

	log.Println("Starting SQS worker pool...")
	workerPool.Start(ctx)
}
