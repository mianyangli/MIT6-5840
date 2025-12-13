package mr

import (
	"errors"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
)

type Coordinator struct {
	Maps              map[int]*MapTask
	Reduces           map[int]*ReduceTask
	TaskIDIncreatment int

	WorkerIDIncreatment int
	Workers             map[int]*WorkerInfo

	NReduce int
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.

func (c *Coordinator) SignIn(args *SignInArgs, reply *SignInreply) error {
	if args.IsSign == true {
		workerid := c.WorkerIDIncreatment
		c.WorkerIDIncreatment++

		c.Workers[workerid] = &WorkerInfo{}
		c.Workers[workerid].WorkerID = workerid
		c.Workers[workerid].Task.SetWorkerID(workerid)
		reply.WorkerID = workerid
		return nil
	} else {
		return errors.New("worker say don`t sign, error")
	}
}

func (c *Coordinator) ReportDone(args *DoneArgs, reply Donereply) error {
	//
	ctask, ok := args.Task.(*MapTask)
	if ok {
		ctask.SetState(TaskCompleted)
		c.Maps[ctask.GetTaskID()] = ctask
	}
	rtask, ok := args.Task.(*ReduceTask)
	if ok {
		rtask.SetState(TaskCompleted)
		c.Reduces[ctask.GetTaskID()] = rtask
	}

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
	ret := false

	return ret
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{}
	len := len(files)

	for i := 0; i < len; i++ {
		taskid := c.TaskIDIncreatment
		c.TaskIDIncreatment++
		c.Maps[taskid] = &MapTask{}
		c.Maps[taskid].SetTaskID(taskid)
		c.Maps[taskid].SetState(TaskIdle)
		c.Maps[taskid].filename = files[i]
	}

	c.NReduce = nReduce
	for i := 0; i < nReduce; i++ {
		taskid := c.TaskIDIncreatment
		c.TaskIDIncreatment++
		c.Reduces[taskid] = &ReduceTask{}
		c.Reduces[taskid].SetTaskID(taskid)
		c.Reduces[taskid].SetState(TaskIdle)
		c.Reduces[taskid].ReduceID = i
	}

	c.server()
	return &c
}
