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
	WorkerID int
	TaskType TaskType
	MapID    int
	ReduceID int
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
	WorkerID int
}

type FetchReply struct {
	TaskType TaskType //返回获取的请求得类型
	Filename string   //如果请求到Map， 则获得文件名
	ReduceID int      //如果是Reduce任务，则有ReduceID
	MapId    int      //如果是Map任务， 则有MapID
	NReduce  int      //Map需要记录一共有多少Reduce，需要将键值对除留余数法假如各个文件
	NMap     int      //Reduce需要知道有多少Map， 从所有的Map中拿到数据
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
