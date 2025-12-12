// 创建task任务基类
package mr

type Task struct {
	WorkerID   int
	WorkerAddr string
	TaskID     int
}

type MapTask struct {
	Task
	//每一个MapTask都有自己它的kv结构
	KeyValues  map[string]string
	ReduceAddr []string
	filename   string
}

type ReduceTask struct {
	Task

	ReduceID   int
	OutPutFile string
}

type TaskInterface interface {
	GetWorkerID() int
	GetWorkerAddr() string
	GetTaskID() int
	SetWorkerID(int)
	SetWorkerAddr(string)
	SetTaskID(int)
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

func (m *MapTask) SetWorkerID(workerid int) {
	m.WorkerID = workerid
}
func (m *MapTask) SetWorkerAddr(workeraddr string) {
	m.WorkerAddr = workeraddr
}

func (m *MapTask) SetTaskID(taskid int) {
	m.TaskID = taskid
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

func (r *ReduceTask) SetWorkerID(workerid int) {
	r.WorkerID = workerid
}
func (r *ReduceTask) SetWorkerAddr(workeraddr string) {
	r.WorkerAddr = workeraddr
}

func (r *ReduceTask) SetTaskID(taskid int) {
	r.TaskID = taskid
}
