package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/gin-gonic/gin"

	"github.com/gaya3ii/aws-go-rag-platform/internal/queue"
	"github.com/gaya3ii/aws-go-rag-platform/internal/store"
)

type Server struct {
	sqsClient   *sqs.Client
	dynamoStore *store.DynamoStore
	queueURL    string
}

type CreateJobRequest struct {
	UserID string `json:"user_id" binding:"required"`
	Prompt string `json:"prompt" binding:"required"`
}

func main() {
	ctx := context.Background()

	cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion("us-east-1"))
	if err != nil {
		log.Fatalf("failed to load SDK config: %v", err)
	}

	sqsClient := sqs.NewFromConfig(cfg)
	dynamoClient := dynamodb.NewFromConfig(cfg)
	dynamoStore := store.NewDynamoStore(dynamoClient, "rag-jobs")

	queueURL := os.Getenv("SQS_QUEUE_URL")
	if queueURL == "" {
		log.Fatal("SQS_QUEUE_URL environment variable is required")
	}

	server := &Server{
		sqsClient:   sqsClient,
		dynamoStore: dynamoStore,
		queueURL:    queueURL,
	}

	r := gin.Default()

	// Health Check
	r.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "healthy"})
	})

	// Async API Routes
	r.POST("/jobs", server.handleCreateJob)
	r.GET("/jobs/:job_id", server.handleGetJob)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	log.Printf("Starting API server on port %s...", port)
	if err := r.Run(":" + port); err != nil {
		log.Fatalf("Server failed to run: %v", err)
	}
}

func (s *Server) handleCreateJob(c *gin.Context) {
	var req CreateJobRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"error":   "INVALID_REQUEST",
			"message": "user_id and prompt are required fields",
		})
		return
	}

	now := time.Now().Format(time.RFC3339)
	jobID := fmt.Sprintf("job-%d", time.Now().UnixNano())

	// 1. Initial state write to DynamoDB
	jobRecord := store.JobRecord{
		JobID:     jobID,
		UserID:    req.UserID,
		Status:    "PENDING",
		Prompt:    req.Prompt,
		CreatedAt: now,
		UpdatedAt: now,
	}

	if err := s.dynamoStore.CreateJob(c.Request.Context(), jobRecord); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"error":   "PERSISTENCE_ERROR",
			"message": "failed to record job state in database",
		})
		return
	}

	// 2. Publish structured payload to SQS FIFO
	jobMsg := queue.InferenceJob{
		JobID:  jobID,
		UserID: req.UserID,
		Prompt: req.Prompt,
	}

	bodyBytes, err := json.Marshal(jobMsg)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "MARSHAL_ERROR"})
		return
	}

	// Unique group per job: jobs run in parallel and a failing job cannot block others.
	groupID := jobID
	dedupID := fmt.Sprintf("%s-%d", jobID, time.Now().UnixNano())

	_, err = s.sqsClient.SendMessage(c.Request.Context(), &sqs.SendMessageInput{
		QueueUrl:               aws.String(s.queueURL),
		MessageBody:            aws.String(string(bodyBytes)),
		MessageGroupId:         aws.String(groupID),
		MessageDeduplicationId: aws.String(dedupID),
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"error":   "QUEUE_ERROR",
			"message": "failed to enqueue job into SQS",
		})
		return
	}

	// 3. 202 Accepted Response
	c.JSON(http.StatusAccepted, gin.H{
		"job_id":     jobID,
		"status":     "PENDING",
		"created_at": now,
		"poll_url":   fmt.Sprintf("/jobs/%s", jobID),
	})
}

func (s *Server) handleGetJob(c *gin.Context) {
	jobID := c.Param("job_id")
	if jobID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "missing job_id parameter"})
		return
	}

	record, err := s.dynamoStore.GetJob(c.Request.Context(), jobID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"error":   "DATABASE_ERROR",
			"message": err.Error(),
		})
		return
	}

	if record == nil {
		c.JSON(http.StatusNotFound, gin.H{
			"error":   "NOT_FOUND",
			"message": fmt.Sprintf("No job found with ID '%s'", jobID),
		})
		return
	}

	c.JSON(http.StatusOK, record)
}
