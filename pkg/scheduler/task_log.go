package scheduler

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"time"
	"unicode/utf8"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	re_builder "github.com/buildbarn/bb-remote-execution/pkg/builder"
	"github.com/prometheus/client_golang/prometheus"
)

// The instance name, target ID, tool invocation ID, correlated invocations
// ID, action mnemonic and status message each take at most this many bytes
// of a line. The instance name prefix, platform and worker ID are not cut.
const taskLogMaximumStringSizeBytes = 1024

// How long shutdown waits for buffered lines to be written.
const taskLogDrainTimeout = time.Second

var inMemoryBuildQueueTaskLogLinesLostTotal = prometheus.NewCounter(
	prometheus.CounterOpts{
		Namespace: "buildbarn",
		Subsystem: "builder",
		Name:      "in_memory_build_queue_task_log_lines_lost_total",
		Help:      "Number of task log lines that were not written, either because the writer fell behind or because writing failed.",
	},
)

// TaskLogTokens is the number of tokens of a pool that a task needs.
type TaskLogTokens struct {
	Name   string `json:"name"`
	Amount uint32 `json:"amount"`
}

// TaskLogLine is one line of the task log. Seq, Boot, the time T and
// the event Ev are always set. Other fields depend on Ev and are left
// out when zero.
type TaskLogLine struct {
	// Seq numbers the lines of one scheduler process. A gap is a lost
	// line. Boot is when that process started, in Unix milliseconds. T
	// is UTC and can go backwards, so order the lines of a Boot by Seq.
	Seq  uint64 `json:"seq"`
	Boot int64  `json:"boot"`
	T    string `json:"t"`
	Ev   string `json:"ev"`

	// Identifies a task within a Boot.
	Task uint64 `json:"task,omitempty"`

	// "queued". InstanceNamePrefix, Platform (a JSON object) and
	// SizeClass name the queue of the task. InstanceNamePrefix and
	// a Name in Tokens together identify a pool.
	ActionHash         string          `json:"action_hash,omitempty"`
	ActionSizeBytes    int64           `json:"action_size_bytes,omitempty"`
	InstanceName       string          `json:"instance_name,omitempty"`
	InstanceNamePrefix string          `json:"instance_name_prefix,omitempty"`
	Platform           json.RawMessage `json:"platform,omitempty"`
	TargetID           string          `json:"target_id,omitempty"`

	// "queued" and "executing".
	SizeClass uint32          `json:"size_class,omitempty"`
	Tokens    []TaskLogTokens `json:"tokens,omitempty"`

	// "attached". A background learning operation, which the
	// scheduler creates itself, has no line.
	Operation               string `json:"operation,omitempty"`
	Priority                int32  `json:"priority,omitempty"`
	ToolInvocationID        string `json:"tool_invocation_id,omitempty"`
	CorrelatedInvocationsID string `json:"correlated_invocations_id,omitempty"`
	ActionMnemonic          string `json:"action_mnemonic,omitempty"`

	// "parked" and "pool": the name of a token pool. "parked" names
	// the task's first pool that is short, or its first pool during
	// the startup grace period. A later wait for another has no line.
	Token string `json:"token,omitempty"`

	// "pool". InstanceNamePrefix and Token name the pool.
	Capacity uint32 `json:"capacity,omitempty"`

	// "executing" and "finished": the worker ID as JSON, null if empty.
	// A "finished" line has none if no worker took the task.
	Worker json.RawMessage `json:"worker,omitempty"`

	// "finished". WorkerRetries counts how often the task was sent to
	// the worker again.
	CompletedByWorker bool   `json:"completed_by_worker,omitempty"`
	Result            string `json:"result,omitempty"`
	ExitCode          int32  `json:"exit_code,omitempty"`
	GRPCCode          string `json:"grpc_code,omitempty"`
	StatusMessage     string `json:"status_message,omitempty"`
	WorkerRetries     int    `json:"worker_retries,omitempty"`

	// "start".
	TokenPoolStartupGracePeriodSeconds float64 `json:"token_pool_startup_grace_period_seconds,omitempty"`
}

type taskLogState struct {
	boot       int64
	lastSeq    uint64
	lastTaskID uint64
}

// observeTaskLogLine and checkTaskLog are set by an internal test, so
// that every scheduler test replays the task log, and compares the
// result against the build queue every time its lock is released.
var (
	observeTaskLogLine func(bq *InMemoryBuildQueue, line *TaskLogLine)
	checkTaskLog       func(bq *InMemoryBuildQueue)
)

// truncateForTaskLog returns the longest prefix of s that encoding/json
// writes in at most taskLogMaximumStringSizeBytes bytes between the quotes.
func truncateForTaskLog(s string) string {
	size := 0
	for i := 0; i < len(s); {
		r, width := utf8.DecodeRuneInString(s[i:])
		switch {
		case r == '"', r == '\\', r == '\b', r == '\f', r == '\n', r == '\r', r == '\t':
			size += 2
		case r < ' ', r == '<', r == '>', r == '&', r == '\u2028', r == '\u2029', r == utf8.RuneError && width == 1:
			// Written as \u and four digits.
			size += 6
		default:
			size += width
		}
		if size > taskLogMaximumStringSizeBytes {
			// Cloned, so that a buffered line does not keep the whole
			// string alive.
			return strings.Clone(s[:i])
		}
		i += width
	}
	return s
}

// logTask is called with the lock held, so TaskLog must not block.
// Only the "start" line is logged without it. Lines logged before
// the lock is released share one T.
func (bq *InMemoryBuildQueue) logTask(now time.Time, line *TaskLogLine) {
	bq.taskLog.lastSeq++
	line.Seq = bq.taskLog.lastSeq
	line.Boot = bq.taskLog.boot
	line.T = now.UTC().Format("2006-01-02T15:04:05.000000Z")
	if observeTaskLogLine != nil {
		observeTaskLogLine(bq, line)
	}
	bq.configuration.TaskLog(line)
}

// startTaskLog logs "start": the scheduler process started. It has
// forgotten every task of an earlier Boot. A worker may still run
// one, and that task's "finished" line never comes.
func (bq *InMemoryBuildQueue) startTaskLog(now time.Time) {
	if bq.configuration.TaskLog == nil {
		return
	}
	bq.taskLog.boot = now.UnixMilli()
	bq.logTask(now, &TaskLogLine{
		Ev:                                 "start",
		TokenPoolStartupGracePeriodSeconds: bq.configuration.TokenPoolStartupGracePeriod.Seconds(),
	})
}

// logTokenPool logs "pool": a token pool and its capacity.
func (bq *InMemoryBuildQueue) logTokenPool(p *tokenPool) {
	if bq.configuration.TaskLog == nil {
		return
	}
	bq.logTask(bq.now, &TaskLogLine{
		Ev:                 "pool",
		InstanceNamePrefix: p.key.instanceNamePrefix.String(),
		Token:              p.key.name,
		Capacity:           p.capacity,
	})
}

func (t *task) getTaskLogTokens() []TaskLogTokens {
	tokens := make([]TaskLogTokens, 0, len(t.tokenRequirements))
	for _, r := range t.tokenRequirements {
		tokens = append(tokens, TaskLogTokens{
			Name:   r.pool.key.name,
			Amount: r.amount,
		})
	}
	return tokens
}

// logTaskQueued logs "queued": a task was queued, or queued again to
// be retried on the largest size class.
func (bq *InMemoryBuildQueue) logTaskQueued(t *task) {
	if bq.configuration.TaskLog == nil {
		return
	}
	if t.logID == 0 {
		bq.taskLog.lastTaskID++
		t.logID = bq.taskLog.lastTaskID
	}
	scq := t.getCurrentSizeClassQueue()
	bq.logTask(bq.now, &TaskLogLine{
		Ev:                 "queued",
		Task:               t.logID,
		ActionHash:         t.desiredState.ActionDigest.GetHash(),
		ActionSizeBytes:    t.desiredState.ActionDigest.GetSizeBytes(),
		InstanceName:       truncateForTaskLog(t.actionDigest.GetInstanceName().String()),
		InstanceNamePrefix: scq.platformQueue.platformKey.GetInstanceNamePrefix().String(),
		Platform:           json.RawMessage(scq.platformQueue.platformKey.GetPlatformString()),
		TargetID:           truncateForTaskLog(t.targetID),
		SizeClass:          scq.sizeClass,
		Tokens:             t.getTaskLogTokens(),
	})
}

// logTaskAttached logs "attached": an Execute() call started waiting
// for a task under a new operation. This can come after the task's
// "parked" or "executing" line. No line says when an operation leaves.
func (bq *InMemoryBuildQueue) logTaskAttached(o *operation, requestMetadata *remoteexecution.RequestMetadata) {
	if bq.configuration.TaskLog == nil {
		return
	}
	bq.logTask(bq.now, &TaskLogLine{
		Ev:                      "attached",
		Task:                    o.task.logID,
		Operation:               o.name,
		Priority:                o.priority,
		ToolInvocationID:        truncateForTaskLog(requestMetadata.GetToolInvocationId()),
		CorrelatedInvocationsID: truncateForTaskLog(requestMetadata.GetCorrelatedInvocationsId()),
		ActionMnemonic:          truncateForTaskLog(requestMetadata.GetActionMnemonic()),
	})
}

// logTaskParked logs "parked": a queued task is set aside for tokens.
// It stays parked until its "executing" or "finished" line, so part
// of that time can be a wait for a worker after the tokens are free.
func (bq *InMemoryBuildQueue) logTaskParked(t *task) {
	if bq.configuration.TaskLog == nil {
		return
	}
	bq.logTask(bq.now, &TaskLogLine{
		Ev:    "parked",
		Task:  t.logID,
		Token: t.blockedPool.key.name,
	})
}

// logTaskExecuting logs "executing": a worker took the task. The task
// holds its tokens from this line to its "finished" line.
func (bq *InMemoryBuildQueue) logTaskExecuting(t *task, w *worker) {
	// task.complete() finishes a queued task through a temporary worker,
	// the only worker whose key is empty. The task did not execute, so it
	// gets no "executing" line.
	if bq.configuration.TaskLog == nil || w.workerKey == "" {
		return
	}
	bq.logTask(bq.now, &TaskLogLine{
		Ev:        "executing",
		Task:      t.logID,
		SizeClass: t.getCurrentSizeClassQueue().sizeClass,
		Tokens:    t.getTaskLogTokens(),
		Worker:    json.RawMessage(w.workerKey),
	})
}

// logTaskFinished logs "finished": the attempt ended. Call it while
// the task still has its worker and tokens, so that this line comes
// before the line of the task that takes them.
func (bq *InMemoryBuildQueue) logTaskFinished(t *task, executeResponse *remoteexecution.ExecuteResponse, completedByWorker bool) {
	if bq.configuration.TaskLog == nil {
		return
	}
	result, grpcCode := re_builder.GetResultAndGRPCCodeFromExecuteResponse(executeResponse)
	line := &TaskLogLine{
		Ev:                "finished",
		Task:              t.logID,
		CompletedByWorker: completedByWorker,
		Result:            result,
		ExitCode:          executeResponse.GetResult().GetExitCode(),
		GRPCCode:          grpcCode,
		StatusMessage:     truncateForTaskLog(executeResponse.GetStatus().GetMessage()),
		WorkerRetries:     t.retryCount,
	}
	if workerKey := t.currentWorker.workerKey; workerKey != "" {
		line.Worker = json.RawMessage(workerKey)
	}
	bq.logTask(bq.now, line)
}

// TaskLogWriter writes lines from a goroutine of its own, so that
// InMemoryBuildQueue never waits for the sink. Lines that don't fit in
// its buffer are dropped and counted.
type TaskLogWriter struct {
	w     io.Writer
	lines chan *TaskLogLine
}

// NewTaskLogWriter creates a TaskLogWriter that buffers at most
// bufferedLines lines. Run() writes them.
func NewTaskLogWriter(w io.Writer, bufferedLines int) *TaskLogWriter {
	return &TaskLogWriter{
		w:     w,
		lines: make(chan *TaskLogLine, bufferedLines),
	}
}

// Write queues a line without blocking.
func (lw *TaskLogWriter) Write(line *TaskLogLine) {
	select {
	case lw.lines <- line:
	default:
		inMemoryBuildQueueTaskLogLinesLostTotal.Inc()
	}
}

func (lw *TaskLogWriter) writeLine(line *TaskLogLine) {
	data, err := json.Marshal(line)
	if err == nil {
		_, err = lw.w.Write(append(data, '\n'))
	}
	if err != nil {
		inMemoryBuildQueueTaskLogLinesLostTotal.Inc()
	}
}

// Run writes lines until the context is done, and then the lines that
// are still buffered. A sink that blocks delays its return by at most
// taskLogDrainTimeout; the write in progress is not cancelled.
func (lw *TaskLogWriter) Run(ctx context.Context) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case line := <-lw.lines:
				lw.writeLine(line)
			case <-ctx.Done():
				for {
					select {
					case line := <-lw.lines:
						lw.writeLine(line)
					default:
						return
					}
				}
			}
		}
	}()
	<-ctx.Done()
	select {
	case <-done:
	case <-time.After(taskLogDrainTimeout):
	}
}
