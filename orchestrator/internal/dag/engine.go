package dag

import (
	"errors"
	"fmt"
	"time"

	"github.com/example/distributed-task-orchestration-platform/orchestrator/internal/events"
)

type Task struct {
	ID           string   `json:"id"`
	DependsOn    []string `json:"depends_on"`
	CompensateID string   `json:"compensate_id"`
}

type Workflow struct {
	ID    string `json:"id"`
	Tasks []Task `json:"tasks"`
}

type Engine struct {
	store events.Store
}

func NewEngine(store events.Store) *Engine {
	return &Engine{store: store}
}

func (e *Engine) Validate(workflow Workflow) error {
	if workflow.ID == "" {
		return errors.New("workflow id is required")
	}
	seen := make(map[string]Task)
	for _, task := range workflow.Tasks {
		if task.ID == "" {
			return errors.New("task id is required")
		}
		if _, exists := seen[task.ID]; exists {
			return fmt.Errorf("duplicate task id %s", task.ID)
		}
		seen[task.ID] = task
	}
	for _, task := range workflow.Tasks {
		for _, dep := range task.DependsOn {
			if _, ok := seen[dep]; !ok {
				return fmt.Errorf("task %s depends on missing %s", task.ID, dep)
			}
		}
	}
	_, err := TopologicalSort(workflow.Tasks)
	return err
}

func (e *Engine) Emit(eventType events.EventType, workflowID string, payload map[string]interface{}) {
	e.store.Append(events.Event{
		ID:         fmt.Sprintf("%s-%d", workflowID, time.Now().UnixNano()),
		WorkflowID: workflowID,
		Type:       eventType,
		Timestamp:  time.Now().UTC(),
		Payload:    payload,
	})
}

func TopologicalSort(tasks []Task) ([]Task, error) {
	inDegree := make(map[string]int)
	graph := make(map[string][]string)

	for _, task := range tasks {
		inDegree[task.ID] = 0
		graph[task.ID] = []string{}
	}

	for _, task := range tasks {
		for _, dep := range task.DependsOn {
			graph[dep] = append(graph[dep], task.ID)
			inDegree[task.ID]++
		}
	}

	queue := make([]string, 0)
	for id, deg := range inDegree {
		if deg == 0 {
			queue = append(queue, id)
		}
	}

	order := make([]Task, 0, len(tasks))
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		for _, task := range tasks {
			if task.ID == id {
				order = append(order, task)
				break
			}
		}

		for _, neighbor := range graph[id] {
			inDegree[neighbor]--
			if inDegree[neighbor] == 0 {
				queue = append(queue, neighbor)
			}
		}
	}

	if len(order) != len(tasks) {
		return nil, errors.New("cycle detected in workflow")
	}

	return order, nil
}
