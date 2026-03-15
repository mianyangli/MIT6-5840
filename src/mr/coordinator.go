package mr

import (
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"strconv"
	"sync"
	"time"
)

type Coordinator struct {
	Maps        map[int]*MapTask
	RunningMaps map[int]*MapTask
	FinishMaps  map[int]*MapTask

	Reduces        map[int]*ReduceTask
	RunningReduces map[int]*ReduceTask
	FinishReduces  map[int]*ReduceTask

	Workers map[int]*WorkerInfo

	MapIDIncreatment    int
	ReduceIDIncreatment int
	WorkerIDIncreatment int

	NReduce      int
	NMap         int
	SecondPhrase bool

	Latch sync.Mutex

	//超时恢复机制
	Timeout int
}

func (c *Coordinator) startTimeoutChecker() {
	go func() {
		for {
			time.Sleep(time.Second)
			c.Latch.Lock()
			//遍历正在执行的maprunning
			now := time.Now().Unix()

			for key, task := range c.RunningMaps {
				if now-task.StartTime > int64(c.Timeout) {
					task.SetWorkerID(-1)
					task.SetState(TaskIdle)
					c.Maps[key] = task
					delete(c.RunningMaps, key)
				}
			}

			//挪回map
			for key, task := range c.RunningReduces {
				if now-task.StartTime > int64(c.Timeout) {
					task.SetWorkerID(-1)
					task.SetState(TaskIdle)
					c.Reduces[key] = task
					delete(c.RunningReduces, key)
				}
			}

			done := c.Done()
			c.Latch.Unlock()

			if done {
				return
			}

		}
	}()
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.

func (c *Coordinator) SignIn(args *SignInArgs, reply *SignInReply) error {
	c.Latch.Lock()
	defer c.Latch.Unlock()

	if args.IsSign == true {
		workerid := c.WorkerIDIncreatment
		c.WorkerIDIncreatment++

		//将WorkerInFo管理起来
		c.Workers[workerid] = &WorkerInfo{}
		c.Workers[workerid].WorkerID = workerid

		//分配workid
		reply.WorkerID = workerid
		return nil
	} else {
		return errors.New("worker say don`t sign, error")
	}
}

func (c *Coordinator) ReportDone(args *DoneArgs, reply *DoneReply) error {
	c.Latch.Lock()
	defer c.Latch.Unlock()

	// 完成任务， 将任务的状态置为完成， 从运行队列中删除， 加入到完成队列
	if args.TaskType == TaskMap {

		//先判断是否已经超时， 否则不能report
		m, ok := c.RunningMaps[args.MapID]
		if !ok || m.GetWorkerID() != args.WorkerID {
			return nil
		}

		oldpathprefix := "mr-Map-" + strconv.Itoa(args.MapID) + "-" + strconv.Itoa(args.WorkerID) + "-Reduce"
		newpathprefix := "mr-Map" + strconv.Itoa(args.MapID) + "-Reduce"
		for i := 0; i < c.NReduce; i++ {
			oldpath := oldpathprefix + strconv.Itoa(i)
			newpath := newpathprefix + strconv.Itoa(i)
			err := os.Rename(oldpath, newpath)
			if err != nil {
				if os.IsNotExist(err) {
					// log.Printf("map task tmp file not found: %v", oldpath)
				} else {
					log.Printf("rename faild: %v", err)
					os.Exit(1)
				}
			}

		}

		m.SetState(TaskCompleted)
		c.FinishMaps[args.MapID] = m
		delete(c.RunningMaps, m.MapID)

		if len(c.FinishMaps) == c.NMap && len(c.RunningMaps) == 0 && len(c.Maps) == 0 {
			c.SecondPhrase = true
		}
		reply.Isdone = true
		return nil
	}
	if args.TaskType == TaskReduce {
		//先判断是否已经超时， 否则不能report
		r, ok := c.RunningReduces[args.ReduceID]
		if !ok || r.GetWorkerID() != args.WorkerID {
			return nil
		}

		oldpath := "mr-out-" + strconv.Itoa(args.WorkerID) + "-" + strconv.Itoa(args.ReduceID)
		newpath := "mr-out-" + strconv.Itoa(args.ReduceID)
		err := os.Rename(oldpath, newpath)
		if err != nil {
			if os.IsNotExist(err) {
				// log.Printf("reduce task tmp file not found: %v", oldpath)
			} else {
				log.Printf("rename faild: %v", err)
				os.Exit(1)
			}
		}
		r.SetState(TaskCompleted)
		delete(c.RunningReduces, r.ReduceID)
		c.FinishReduces[r.ReduceID] = r
		reply.Isdone = true
		c.Done()
		return nil
	}

	return errors.New("ReportDone occur unkonwn error")
}

func (c *Coordinator) FetchTask(args *FetchArgs, reply *FetchReply) error {
	c.Latch.Lock()
	defer c.Latch.Unlock()
	if c.Done() {
		reply.TaskType = TaskExit
		return nil
	}
	// 分配任务， 随机从任务队列中拿到任务， 拿到后， 从队列中删除， 加入到运行队列。

	// 1.第一阶段， 分配Map任务
	if c.SecondPhrase == false {
		if len(c.Maps) != 0 {
			for k, v := range c.Maps {
				//拿到了Map任务， 先更新Map任务的状态
				v.SetWorkerID(args.WorkerID)
				v.SetState(TaskInProgress)
				v.SetStartTime(time.Now().Unix())
				c.RunningMaps[k] = v
				delete(c.Maps, k)

				//更新Worker的状态
				c.Workers[args.WorkerID].TaskType = TaskMap
				c.Workers[args.WorkerID].MapID = k

				//返回Map任务所需的各项值
				reply.TaskType = v.TaskType
				reply.MapId = v.MapID
				reply.Filename = v.Filename
				reply.NReduce = v.NReduce
				break
			}
		} else {
			reply.TaskType = TaskWait
		}
		return nil

	} else if c.SecondPhrase == true { // 2.第二阶段， 分配Reduce任务
		if len(c.Reduces) != 0 {
			for k, v := range c.Reduces {
				//先更新Reduce任务的状态
				v.SetWorkerID(args.WorkerID)
				v.SetState(TaskInProgress)
				v.SetStartTime(time.Now().Unix())
				c.RunningReduces[k] = v
				delete(c.Reduces, k)

				//更新Reduce的状态
				c.Workers[args.WorkerID].TaskType = TaskReduce
				c.Workers[args.WorkerID].ReduceID = k

				//返回获取到的Reduce信息
				reply.TaskType = v.TaskType
				reply.ReduceID = v.ReduceID
				reply.NMap = v.NMap
				break
			}
		} else {
			reply.TaskType = TaskWait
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

	if len(c.Maps) == 0 &&
		len(c.RunningMaps) == 0 &&
		len(c.FinishMaps) == c.NMap &&
		len(c.Reduces) == 0 &&
		len(c.RunningReduces) == 0 &&
		len(c.FinishReduces) == c.NReduce {
		ret = true
	}
	return ret
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {

	c := Coordinator{
		Maps:        make(map[int]*MapTask),
		RunningMaps: make(map[int]*MapTask),
		FinishMaps:  make(map[int]*MapTask),

		Reduces:        make(map[int]*ReduceTask),
		RunningReduces: make(map[int]*ReduceTask),
		FinishReduces:  make(map[int]*ReduceTask),

		Workers: make(map[int]*WorkerInfo),
	}
	len := len(files)
	c.NMap = len
	c.NReduce = nReduce
	c.MapIDIncreatment = 0
	c.ReduceIDIncreatment = 0

	fmt.Printf("Maps count: %v, Reduces count: %v\n", c.NMap, c.NReduce)

	for i := 0; i < c.NMap; i++ {
		mapid := c.MapIDIncreatment
		c.MapIDIncreatment++

		c.Maps[mapid] = &MapTask{}
		c.Maps[mapid].SetState(TaskIdle)
		c.Maps[mapid].SetType(TaskMap)
		c.Maps[mapid].SetWorkerID(-1)

		c.Maps[mapid].Filename = files[i]
		c.Maps[mapid].NReduce = c.NReduce
		c.Maps[mapid].MapID = mapid

		fmt.Printf("Maps index: %v\n", mapid)
	}

	for i := 0; i < nReduce; i++ {
		reduceid := c.ReduceIDIncreatment
		c.ReduceIDIncreatment++

		c.Reduces[reduceid] = &ReduceTask{}
		c.Reduces[reduceid].SetState(TaskIdle)
		c.Reduces[reduceid].SetType(TaskReduce)
		c.Reduces[reduceid].SetWorkerID(-1)

		c.Reduces[reduceid].NMap = c.NMap
		c.Reduces[reduceid].ReduceID = reduceid

		fmt.Printf("Reduce index : %v\n", reduceid)
	}

	c.Timeout = 10
	c.startTimeoutChecker()
	c.server()
	return &c
}
