package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import (
	"os"
	"strconv"

	"6.5840/mr"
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

type WorkerState int

const (
	IDLESTATE WorkerState = iota
)

type TaskType int

const (
	MAPPING TaskType = iota
	REDUCING
)

/* worker request task*/
type WorkerRequestTaskRPC struct {
	worker_id_    int
	worker_state_ WorkerState
}

/* corrdinate response task*/
type CorrResponseMappingTaskRPC struct {
	task_id_        int
	task_type_      TaskType
	task_name_file_ string
}

type CorrResponseReducingTaskRPC struct {
	task_id_   int
	task_type_ TaskType

	/* all the map worker, and get the file by reducing index and map workers*/
	mapping_worker_id_ []int
	reducing_id_       int
}

/* worker response state*/
type MappingWorkerFinishTaskRPC struct {
	work_id_ int
	task_id_ int

	reducing_files_ []string
}

type ReduceReadFromMapRPC struct {
	reducing_id_ int
}

type MapSendToReduceRPC struct {
	recv_kvs_ []mr.KeyValue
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
