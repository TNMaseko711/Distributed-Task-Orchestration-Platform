package scheduler

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/example/distributed-task-orchestration-platform/orchestrator/internal/dag"
	"github.com/example/distributed-task-orchestration-platform/orchestrator/internal/events"
)

type WorkflowRequest struct {
	Workflow dag.Workflow `json:"workflow"`
}

type WorkflowResponse struct {
	WorkflowID string   `json:"workflow_id"`
	Order      []string `json:"execution_order"`
}

type LocalScheduler struct {
	engine *dag.Engine
	store  events.Store
	logger *log.Logger
}

func NewLocalScheduler(engine *dag.Engine, store events.Store, logger *log.Logger) *LocalScheduler {
	return &LocalScheduler{engine: engine, store: store, logger: logger}
}

func (s *LocalScheduler) Submit(ctx context.Context, req WorkflowRequest) (WorkflowResponse, error) {
	if err := s.engine.Validate(req.Workflow); err != nil {
		return WorkflowResponse{}, err
	}

	order, err := dag.TopologicalSort(req.Workflow.Tasks)
	if err != nil {
		return WorkflowResponse{}, err
	}

	s.engine.Emit("workflow_started", req.Workflow.ID, map[string]interface{}{"task_count": len(req.Workflow.Tasks)})

	orderIDs := make([]string, 0, len(order))
	for _, task := range order {
		select {
		case <-ctx.Done():
			return WorkflowResponse{}, errors.New("workflow submission canceled")
		default:
		}

		orderIDs = append(orderIDs, task.ID)
		s.engine.Emit("task_scheduled", req.Workflow.ID, map[string]interface{}{"task_id": task.ID})
		s.engine.Emit("task_started", req.Workflow.ID, map[string]interface{}{"task_id": task.ID})

		simulatedDuration := 50 * time.Millisecond
		timer := time.NewTimer(simulatedDuration)
		select {
		case <-ctx.Done():
			timer.Stop()
			return WorkflowResponse{}, errors.New("workflow execution canceled")
		case <-timer.C:
		}

		s.engine.Emit("task_completed", req.Workflow.ID, map[string]interface{}{"task_id": task.ID})
		s.logger.Printf("task %s completed", task.ID)
	}

	s.engine.Emit("workflow_completed", req.Workflow.ID, map[string]interface{}{"task_count": len(req.Workflow.Tasks)})

	return WorkflowResponse{WorkflowID: req.Workflow.ID, Order: orderIDs}, nil
}
