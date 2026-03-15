// 创建task任务基类
package mr

import (
	"6.5840/labgob"
)

func init() {
	labgob.Register(&MapTask{})
	labgob.Register(&ReduceTask{})
	labgob.Register(&Task{})
}

type TaskState int

const (
	TaskIdle TaskState = iota
	TaskInProgress
	TaskCompleted
	TaskError
)

type TaskType int

const (
	TaskNone TaskType = iota
	TaskMap
	TaskReduce
	TaskWait
	TaskExit
)

type Task struct {
	WorkerID  int
	TaskType  TaskType
	State     TaskState
	StartTime int64
}

type MapTask struct {
	Task
	//每一个MapTask都有自己它的kv结构
	Filename string
	MapID    int
	NReduce  int
}

type ReduceTask struct {
	Task

	ReduceID int
	NMap     int
}

type TaskInterface interface {
	GetWorkerID() int
	GetType() TaskType
	GetState() TaskState
	GetStartTime() int64
	SetWorkerID(int)
	SetType(TaskType)
	SetState(TaskState)
	SetStartTime(int64)
}

func (t *Task) GetWorkerID() int {
	return t.WorkerID
}

func (t *Task) GetState() TaskState {
	return t.State
}

func (t *Task) GetType() TaskType {
	return t.TaskType
}
func (t *Task) GetStartTime() int64 {
	return t.StartTime
}

func (t *Task) SetWorkerID(workerid int) {
	t.WorkerID = workerid
}

func (t *Task) SetState(state TaskState) {
	t.State = state
}

func (t *Task) SetType(tp TaskType) {
	t.TaskType = tp
}

func (t *Task) SetStartTime(time int64) {
	t.StartTime = time
}

// Map
func (m *MapTask) GetWorkerID() int {
	return m.WorkerID
}

func (m *MapTask) GetState() TaskState {
	return m.State
}

func (m *MapTask) GetType() TaskType {
	return m.TaskType
}
func (m *MapTask) GetStartTime() int64 {
	return m.StartTime
}

func (m *MapTask) SetWorkerID(workerid int) {
	m.WorkerID = workerid
}

func (m *MapTask) SetState(state TaskState) {
	m.State = state
}

func (m *MapTask) SetType(tp TaskType) {
	m.TaskType = tp
}
func (m *MapTask) SetStartTime(time int64) {
	m.StartTime = time
}

// Reduce
func (r *ReduceTask) GetWorkerID() int {
	return r.WorkerID
}

func (r *ReduceTask) GetType() TaskType {
	return r.TaskType
}
func (r *ReduceTask) GetState() TaskState {
	return r.State
}

func (r *ReduceTask) GetStartTime() int64 {
	return r.StartTime
}

func (r *ReduceTask) SetWorkerID(workerid int) {
	r.WorkerID = workerid
}

func (r *ReduceTask) SetType(tp TaskType) {
	r.TaskType = tp
}

func (r *ReduceTask) SetState(state TaskState) {
	r.State = state
}

func (r *ReduceTask) SetStartTime(time int64) {
	r.StartTime = time
}
