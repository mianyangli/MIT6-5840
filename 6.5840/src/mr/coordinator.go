package mr

import (
	"fmt"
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

// Map中要有分区， 分区时N个大小的数组
type MapTask struct {

	//Map一直应有的数据
	task_id_    int       // 任务的唯一id
	task_state_ TaskState // 任务执行的状态
	input_file_ string    // 输入文件的文件名

	worker_id_   int    // 机器的标识
	worker_addr_ string // 任务所在的地址

	//Map完成时的数据
	output_file_addr_ []string // 中间文件的所在位置
	output_file_size_ []int    // 中间文件的体积
}

// 所以Reduce中要有地址， 地址是一个集合。
type ReduceTask struct {
	//Reduce一直应有的数据
	task_id_ int // 任务的唯一id

	worker_id_   int    // 机器的标识
	worker_addr_ string // 任务所在的地址

	reduce_task_state_ TaskState // 任务执行的状态
	reduce_files_      []string  // reduce任务执行的地址
}

type Coordinator struct {
	// Your definitions here.
	idle_mapping_      map[int]MapTask
	running_mapping_   map[int]MapTask
	completed_mappint_ map[int]MapTask

	idle_reducing_      map[int]ReduceTask
	running_reducing_   map[int]ReduceTask
	completed_reducing_ map[int]ReduceTask

	last_task_id_   int
	last_worker_id_ int
	reduce_idx_     map[int]struct{}

	workers_ map[int]WorkerArgs

	second_phrase_ bool
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

func (c *Coordinator) RegisterWorker(args *WorkerArgs, reply *CoorReply) error {
	args.worker_id_ = c.last_worker_id_ // 初始化worker工作器的id
	c.last_worker_id_++

	c.workers_[args.worker_id_] = *args // 利用协调器将工作器管理起来
	return nil
}

func (c *Coordinator) ReportTaskRPC(args *WorkerArgs, reply *CoorReply) {
	if args.task_type_ == MAPPING {
		tar_map := c.running_mapping_[args.task_id_]
		tar_map.output_file_addr_ = args.output_file_addr_
		tar_map.output_file_size_ = args.output_file_size_
		delete(c.running_mapping_, args.task_id_)
		c.completed_mappint_[args.task_id_] = tar_map

		if len(c.completed_mappint_) == len(c.reduce_idx_) {
			c.second_phrase_ = true
			for _, tmap := range c.completed_mappint_ {
				for k := range c.reduce_idx_ {
					newreduce_files := c.idle_reducing_[k]
					if newreduce_files.task_id_ == 0 {
						c.last_task_id_++
						newreduce_files.task_id_ = c.last_task_id_
					}
					newreduce_files.worker_id_ = 0
					newreduce_files.worker_addr_ = ""
					newreduce_files.reduce_task_state_ = StateIdle

					newreduce_files.reduce_files_ = append(newreduce_files.reduce_files_, tmap.output_file_addr_[k])
					c.idle_reducing_[k] = newreduce_files
				}
			}
		}

	} else if args.task_type_ == REDUCING {

	}
}

// mapping工作器向协调器申请map任务，协调器需要知道这个工作器的基本信息， 比如这个工作器的地址，以及这个工作器的编号。
// 需要地址， 工作编号， 申请类型
// 然后传回的时候， 需要传回来map的文件位置，
func (c *Coordinator) RequestTaskPRC(args *WorkerArgs, reply *CoorReply) error {

	if args.worker_id_ <= 0 ||
		args.worker_addr_ == "" ||
		args.task_type_ == REDUCING ||
		args.task_id_ == 0 ||
		args.task_state_ != StateIdle {

		return fmt.Errorf("invalid task type or state")
	}

	if len(c.idle_mapping_) > 0 {

		// 定义一个kv变量， 用于取出空闲的map任务
		var tarint int
		var tartask MapTask

		// 取出空闲的map任务， k是标识符， v是任务属性
		for k, v := range c.idle_mapping_ {
			tarint = k
			tartask = v
			break
		}

		// 先修改任务状态, 变为运行时
		tartask.task_state_ = StateRunning

		// 修改属性， 工作器id和地址, 将文件名带给map工作器
		tartask.worker_id_ = args.worker_id_
		tartask.worker_addr_ = args.worker_addr_

		reply.has_task_ = true
		reply.task_id_ = tarint
		reply.task_type_ = MAPPING
		reply.mapping_name_file_ = tartask.input_file_

		//修改map列表
		delete(c.idle_mapping_, tarint)
		c.running_mapping_[tarint] = tartask

		return nil
	}

	if c.second_phrase_ == true && len(c.reduce_idx_) > 0 {

		var tar_redu_id int

		for redu_i := range c.reduce_idx_ {
			tar_redu_id = redu_i
		}

		redu_val := c.idle_reducing_[tar_redu_id]
		redu_val.worker_id_ = args.worker_id_
		redu_val.worker_addr_ = args.worker_addr_
		redu_val.reduce_task_state_ = StateRunning

		reply.has_task_ = true
		reply.task_id_ = c.idle_reducing_[tar_redu_id].task_id_
		reply.task_type_ = REDUCING
		reply.reduce_files_ = redu_val.reduce_files_
		reply.reduce_idx_ = tar_redu_id

		delete(c.idle_reducing_, tar_redu_id)
		c.running_reducing_[tar_redu_id] = redu_val
		return nil
	}

	reply.has_task_ = false
	println("has no MapTask, return error")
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

	c.idle_mapping_ = make(map[int]MapTask)
	c.running_mapping_ = make(map[int]MapTask)
	c.completed_mappint_ = make(map[int]MapTask)

	c.idle_reducing_ = make(map[int]ReduceTask)
	c.running_reducing_ = make(map[int]ReduceTask)
	c.completed_reducing_ = make(map[int]ReduceTask)

	for i := 1; i < nReduce; i++ {
		c.reduce_idx_[i] = struct{}{}
	}

	// Your code here.
	for i := 0; i < len(files); i++ {
		c.last_task_id_++
		this_task := MapTask{
			task_id_:    c.last_task_id_,
			task_state_: StateIdle,
			input_file_: files[i],
		}
		c.idle_mapping_[c.last_task_id_] = this_task
	}

	c.last_worker_id_ = 1
	c.second_phrase_ = false
	c.server()
	return &c
}
