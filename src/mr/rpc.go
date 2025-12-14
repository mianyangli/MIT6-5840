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

type DoneArgs struct {
	Task TaskInterface
	//首先完成args里面有maptask的结果， 或者reduce的结果。
}

type DoneReply struct {
	Isdone bool
}

type SignInArgs struct {
	IsSign bool
}

type SignInReply struct {
	WorkerID int
}

type FetchArgs struct {
	WorkerIF *WorkerInfo
}

type FetchReply struct {
	Task TaskInterface
}

// Add your RPC definitions here.

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
