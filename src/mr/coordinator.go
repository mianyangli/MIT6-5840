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
	Maps        map[int]*MapTask
	RunningMaps map[int]*MapTask
	FinishMaps  map[int]*MapTask

	Reduces        map[int]*ReduceTask
	RunningReduces map[int]*ReduceTask
	FinishReduces  map[int]*ReduceTask

	Workers map[int]*WorkerInfo

	TaskIDIncreatment   int
	WorkerIDIncreatment int

	NReduce      int
	NMap         int
	SecondPhrase bool
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.

func (c *Coordinator) SignIn(args *SignInArgs, reply *SignInReply) error {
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

func (c *Coordinator) ReportDone(args *DoneArgs, reply DoneReply) error {
	// 完成任务， 将任务的状态置为完成， 从运行队列中删除， 加入到完成队列

	ctask, ok := args.Task.(*MapTask)
	if ok {
		ctask.SetState(TaskCompleted)
		delete(c.RunningReduces, ctask.GetTaskID())
		c.FinishMaps[ctask.GetTaskID()] = ctask
		if len(c.FinishMaps) == c.NMap && len(c.RunningMaps) == 0 && len(c.Maps) == 0 {
			c.SecondPhrase = true
		}

		return nil
	}
	rtask, ok := args.Task.(*ReduceTask)
	if ok {
		rtask.SetState(TaskCompleted)
		delete(c.RunningReduces, rtask.GetTaskID())
		c.FinishReduces[rtask.GetTaskID()] = rtask
		return nil
	}

	return errors.New("ReportDone occur unkonwn error")
}

func (c *Coordinator) FetchTask(args *FetchArgs, reply *FetchReply) error {
	// 分配任务， 随机从任务队列中拿到任务， 拿到后， 从队列中删除， 加入到运行队列。

	// 1.第一阶段， 分配Map任务
	if !c.SecondPhrase {
		if len(c.Maps) != 0 {
			for k, v := range c.Maps {

				v.SetState(TaskInProgress)
				reply.Task = v
				delete(c.Maps, k)
			}
		} else {
			reply.Task = nil
		}

		return nil

	} else if c.SecondPhrase == true { // 2.第二阶段， 分配Reduce任务
		if len(c.Reduces) != 0 {
			for k, v := range c.Reduces {
				v.SetState(TaskInProgress)
				reply.Task = v
				delete(c.Reduces, k)
			}
		} else {
			reply.Task = nil
		}
		return nil
	} else {
		return errors.New("Fetch Task occur unkonwn error")
	}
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
	c.NMap = len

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
