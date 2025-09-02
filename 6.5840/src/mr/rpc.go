package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import (
	"os"
	"strconv"
)

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.

type TaskType int

const (
	MAPPING TaskType = iota
	REDUCING
)

type CoorReply struct {
	has_task_  bool
	task_id_   int
	task_type_ TaskType

	//如果是Map任务， 则拿到分片
	mapping_name_file_ string

	//如果是Reduce任务，类型Reduce， 要知道所有的Map任务的地址以及其中对应标识的分区
	reduce_files_ []string
	reduce_idx_   int
}

type WorkerArgs struct {
	worker_id_   int
	worker_addr_ string

	task_id_    int
	task_type_  TaskType
	task_state_ TaskState

	//Map完成时的数据
	output_file_addr_ []string // 中间文件的所在位置
	output_file_size_ []int    // 中间文件的体积
}

/* coordinator check state*/

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
