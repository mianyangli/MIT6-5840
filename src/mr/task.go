// 创建task任务基类
package mr

type TaskState int

const (
	TaskIdle TaskState = iota
	TaskInProgress
	TaskCompleted
	TaskError
)

type Task struct {
	WorkerID   int
	WorkerAddr string
	TaskID     int
	State      TaskState
}

type MapTask struct {
	Task
	//每一个MapTask都有自己它的kv结构
	ReduceAddr map[int]string
	filename   string
}

type ReduceTask struct {
	Task

	ReduceID       int
	OutPutFileName string
}

type TaskInterface interface {
	GetWorkerID() int
	GetWorkerAddr() string
	GetTaskID() int
	GetState() TaskState
	SetWorkerID(int)
	SetWorkerAddr(string)
	SetTaskID(int)
	SetState(TaskState)
}

func (m *MapTask) GetWorkerID() int {
	return m.WorkerID
}
func (m *MapTask) GetWorkerAddr() string {
	return m.WorkerAddr
}

func (m *MapTask) GetTaskID() int {
	return m.TaskID
}

func (m *MapTask) GetState() TaskState {
	return m.State
}

func (m *MapTask) SetWorkerID(workerid int) {
	m.WorkerID = workerid
}
func (m *MapTask) SetWorkerAddr(workeraddr string) {
	m.WorkerAddr = workeraddr
}

func (m *MapTask) SetTaskID(taskid int) {
	m.TaskID = taskid
}

func (m *MapTask) SetState(state TaskState) {
	m.State = state
}

func (r *ReduceTask) GetWorkerID() int {
	return r.WorkerID
}
func (r *ReduceTask) GetWorkerAddr() string {
	return r.WorkerAddr
}

func (r *ReduceTask) GetTaskID() int {
	return r.TaskID
}

func (r *ReduceTask) GetState() TaskState {
	return r.State
}

func (r *ReduceTask) SetWorkerID(workerid int) {
	r.WorkerID = workerid
}
func (r *ReduceTask) SetWorkerAddr(workeraddr string) {
	r.WorkerAddr = workeraddr
}

func (r *ReduceTask) SetTaskID(taskid int) {
	r.TaskID = taskid
}

func (r *ReduceTask) SetState(state TaskState) {
	r.State = state
}
