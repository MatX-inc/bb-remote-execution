package scheduler

import (
	"encoding/json"
	"fmt"
	"slices"
	"sync"

	scheduler_invocation "github.com/buildbarn/bb-remote-execution/pkg/scheduler/invocation"
	"github.com/buildbarn/bb-storage/pkg/clock"
)

// The task log of every build queue these tests create is replayed.
// The replay is compared with the build queue each time its lock is
// released, so a log that gets a change wrong fails the test.
func init() {
	// Production sets neither variable. Run logTask() and leave()
	// once with both unset.
	bq := NewInMemoryBuildQueue(nil, clock.SystemClock, nil, &InMemoryBuildQueueConfiguration{TaskLog: func(*TaskLogLine) {}}, 0, nil, nil, nil, nil, nil)
	bq.enter(bq.now)
	bq.leave()

	observeTaskLogLine = func(bq *InMemoryBuildQueue, line *TaskLogLine) {
		r, _ := taskLogReplays.LoadOrStore(bq, &taskLogReplay{
			tasks:    map[uint64]*taskLogReplayTask{},
			capacity: map[string]uint32{},
			inUse:    map[string]uint32{},
		})
		r.(*taskLogReplay).observe(bq, line)
	}
	checkTaskLog = func(bq *InMemoryBuildQueue) {
		if r, ok := taskLogReplays.Load(bq); ok {
			r.(*taskLogReplay).check(bq)
		} else if bq.configuration.TaskLog != nil {
			panic("Task log is on, but has no lines")
		}
	}
}

// Keyed by build queue. A replay is only used with the lock of its
// build queue held.
var taskLogReplays sync.Map

const (
	taskLogStageQueued    = "queued"
	taskLogStageParked    = "parked"
	taskLogStageExecuting = "executing"
	taskLogStageFinished  = "finished"
)

type taskLogReplayTask struct {
	stage              string
	instanceNamePrefix string
	platform           string
	sizeClass          uint32
	tokens             []TaskLogTokens
	// Set if the current or last attempt was given to a worker.
	worker string
	// Set if a worker completed the last attempt.
	completedByWorker bool
	operations        map[string]struct{}
}

type taskLogReplay struct {
	lastSeq    uint64
	tasks      map[uint64]*taskLogReplayTask
	unfinished int
	// Keyed by taskLogPoolKey(). inUse counts the tokens that executing
	// tasks hold.
	capacity map[string]uint32
	inUse    map[string]uint32
}

func taskLogPoolKey(instanceNamePrefix, name string) string {
	return instanceNamePrefix + "\x00" + name
}

func (r *taskLogReplay) observe(bq *InMemoryBuildQueue, line *TaskLogLine) {
	fail := func(format string, args ...any) {
		panic(fmt.Sprintf("Task log line %d (%s of task %d): %s", line.Seq, line.Ev, line.Task, fmt.Sprintf(format, args...)))
	}
	if _, err := json.Marshal(line); err != nil {
		fail("cannot be written: %s", err)
	}
	if line.Seq != r.lastSeq+1 {
		fail("follows line %d", r.lastSeq)
	}
	r.lastSeq = line.Seq
	// "start" is logged before bq.now is set, so its T is not compared.
	if line.Boot != bq.taskLog.boot || (line.Ev != "start" && line.T != bq.now.UTC().Format("2006-01-02T15:04:05.000000Z")) {
		fail("has boot %d and time %#v, at %s", line.Boot, line.T, bq.now)
	}

	if line.Ev == "start" {
		if line.Seq != 1 {
			fail("is not the first line")
		}
		return
	}
	if line.Ev == "pool" {
		key := taskLogPoolKey(line.InstanceNamePrefix, line.Token)
		if _, ok := r.capacity[key]; ok || line.Token == "" {
			fail("pool %#v is not new", line.Token)
		}
		r.capacity[key] = line.Capacity
		return
	}
	t, ok := r.tasks[line.Task]
	if line.Ev == "queued" {
		if !ok {
			if line.Task != uint64(len(r.tasks))+1 {
				fail("is not the next new task")
			}
			t = &taskLogReplayTask{
				instanceNamePrefix: line.InstanceNamePrefix,
				platform:           string(line.Platform),
				tokens:             line.Tokens,
				operations:         map[string]struct{}{},
			}
			r.tasks[line.Task] = t
		} else if t.stage != taskLogStageFinished || !t.completedByWorker {
			// Only attempts that a worker reported as failed
			// are retried.
			fail("task is %s, completed by worker: %t", t.stage, t.completedByWorker)
		} else if t.instanceNamePrefix != line.InstanceNamePrefix || t.platform != string(line.Platform) || !slices.Equal(t.tokens, line.Tokens) {
			fail("retry is of another platform, or needs other tokens")
		}
		t.stage, t.worker, t.sizeClass = taskLogStageQueued, "", line.SizeClass
		r.unfinished++
		return
	}
	if !ok {
		fail("task was never queued")
	}
	if t.stage == taskLogStageFinished {
		fail("task is finished")
	}
	switch line.Ev {
	case "attached":
		if _, ok := t.operations[line.Operation]; ok || line.Operation == "" {
			fail("operation %#v is not new", line.Operation)
		}
		t.operations[line.Operation] = struct{}{}
	case "parked":
		if t.stage != taskLogStageQueued {
			fail("task is %s", t.stage)
		}
		// The first pool that is short according to the task log
		// itself, or the first pool of all during the grace period.
		short := ""
		for _, tokens := range t.tokens {
			key := taskLogPoolKey(t.instanceNamePrefix, tokens.Name)
			if bq.tokenPoolStartupGraceActive || uint64(r.inUse[key])+uint64(tokens.Amount) > uint64(r.capacity[key]) {
				short = tokens.Name
				break
			}
		}
		if line.Token == "" || line.Token != short {
			fail("names pool %#v, but the first short pool is %#v", line.Token, short)
		}
		t.stage = taskLogStageParked
	case "executing":
		if t.stage == taskLogStageExecuting {
			fail("task is executing")
		}
		if len(line.Worker) == 0 || line.SizeClass != t.sizeClass || !slices.Equal(t.tokens, line.Tokens) {
			fail("has worker %#v, size class %d and tokens %v", string(line.Worker), line.SizeClass, line.Tokens)
		}
		t.stage, t.worker = taskLogStageExecuting, string(line.Worker)
		for _, tokens := range t.tokens {
			// Fails unless the line of the task that returned
			// these tokens came first.
			key := taskLogPoolKey(t.instanceNamePrefix, tokens.Name)
			held := uint64(r.inUse[key]) + uint64(tokens.Amount)
			if held > uint64(r.capacity[key]) {
				fail("%d tokens of pool %#v are held, of %d", held, tokens.Name, r.capacity[key])
			}
			r.inUse[key] += tokens.Amount
		}
	case "finished":
		if string(line.Worker) != t.worker || (t.worker != "") != (t.stage == taskLogStageExecuting) {
			fail("has worker %#v, but task is %s on worker %#v", string(line.Worker), t.stage, t.worker)
		}
		if line.Result == "" || (line.CompletedByWorker && t.worker == "") {
			fail("has result %#v, completed by worker: %t", line.Result, line.CompletedByWorker)
		}
		if t.stage == taskLogStageExecuting {
			for _, tokens := range t.tokens {
				r.inUse[taskLogPoolKey(t.instanceNamePrefix, tokens.Name)] -= tokens.Amount
			}
		}
		t.stage, t.completedByWorker = taskLogStageFinished, line.CompletedByWorker
		r.unfinished--
	default:
		fail("unknown event")
	}
}

func (r *taskLogReplay) check(bq *InMemoryBuildQueue) {
	if bq.taskLog.lastSeq != r.lastSeq {
		panic(fmt.Sprintf("Task log has %d lines, of which %d were observed", bq.taskLog.lastSeq, r.lastSeq))
	}

	unfinished := map[uint64]struct{}{}
	for _, o := range bq.operationsNameMap {
		t := o.task
		fail := func(format string, args ...any) {
			panic(fmt.Sprintf("Task %d of operation %s: %s", t.logID, o.name, fmt.Sprintf(format, args...)))
		}
		rt, ok := r.tasks[t.logID]
		if !ok {
			fail("is not in the task log")
		}
		if _, ok := rt.operations[o.name]; !ok && !slices.Equal(o.invocation.invocationKeys, scheduler_invocation.BackgroundLearningKeys) {
			fail("operation is not in the task log")
		}

		stage, worker := taskLogStageQueued, ""
		switch {
		case t.executeResponse != nil:
			stage = taskLogStageFinished
		case t.currentWorker != nil:
			stage, worker = taskLogStageExecuting, string(t.currentWorker.workerKey)
		case t.blockedPool != nil:
			stage = taskLogStageParked
		}
		if stage != rt.stage || (stage == taskLogStageExecuting && worker != rt.worker) {
			fail("is %s on worker %#v, but %s on worker %#v according to the task log", stage, worker, rt.stage, rt.worker)
		}
		if stage != taskLogStageFinished {
			unfinished[t.logID] = struct{}{}
			scq := t.getCurrentSizeClassQueue()
			if platform := scq.platformQueue.platformKey.GetPlatformString(); platform != rt.platform || scq.sizeClass != rt.sizeClass {
				fail("is of size class %d of platform %s, but %d of %s according to the task log", scq.sizeClass, platform, rt.sizeClass, rt.platform)
			}
		}
	}
	if len(unfinished) != r.unfinished {
		panic(fmt.Sprintf("%d tasks are not finished, but %d according to the task log", len(unfinished), r.unfinished))
	}

	for poolKey, p := range bq.tokenPools {
		key := taskLogPoolKey(poolKey.instanceNamePrefix.String(), poolKey.name)
		if capacity, ok := r.capacity[key]; !ok || capacity != p.capacity || r.inUse[key] != p.inUse {
			panic(fmt.Sprintf("Token pool %#v has %d of %d tokens in use, but %d of %d according to the task log", poolKey.name, p.inUse, p.capacity, r.inUse[key], capacity))
		}
	}
}
