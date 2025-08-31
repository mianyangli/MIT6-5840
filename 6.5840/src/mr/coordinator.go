package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
)

type TaskState string

const (
	StateIdle      TaskState = "idle"      // 空闲
	StateRunning   TaskState = "running"   // 运行中
	StateCompleted TaskState = "completed" // 完成
	StateFailed    TaskState = "failed"    // 失败
)

type MapTask struct {
	task_id_          int       // 任务的唯一id
	worker_id_        int       // 机器的标识
	map_task_state_   TaskState // 任务执行的状态
	map_task_addr_    string    // 任务所在的地址
	input_file_       string    // 输入文件的文件名
	output_file_addr_ []string  // 中间文件的所在位置
	output_file_size_ []int     // 中间文件的体积
}

type ReduceTask struct {
	task_id_           int       // 任务的唯一id
	worker_id_         int       // 机器的标识
	reduce_task_state_ TaskState // 任务执行的状态
	reduce_task_addr_  string    // 任务所在的地址
}

type Coordinator struct {
	// Your definitions here.
	mapping_  map[int]MapTask
	reducing_ map[int]ReduceTask

	last_task_id_ int
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	ret := true

	// Your code here.

	return ret
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{}
	c.last_task_id_ = 0

	c.mapping_ = make(map[int]MapTask)
	c.reducing_ = make(map[int]ReduceTask)

	// Your code here.
	for i := 0; i < len(files); i++ {
		c.last_task_id_++
		this_task := MapTask{
			task_id_:        c.last_task_id_,
			map_task_state_: StateIdle,
			input_file_:     files[i],
		}
		c.mapping_[c.last_task_id_] = MapTask{}
		c.mapping_[c.last_task_id_] = this_task
	}

	c.server()
	return &c
}
