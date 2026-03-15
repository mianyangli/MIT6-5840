package mr

import (
	"bufio"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
	"sort"
	"strconv"
	"strings"
)

// Map functions return a slice of KeyValue.

type KeyValue struct {
	Key   string
	Value string
}
type ByKey []KeyValue

// for sorting by key.
func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

type WorkerInfo struct {
	WorkerID int

	TaskType TaskType
	MapID    int
	ReduceID int
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.

func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

func Done(WorkerIF *WorkerInfo) {
	args := &DoneArgs{}
	args.TaskType = WorkerIF.TaskType
	args.MapID = WorkerIF.MapID
	args.ReduceID = WorkerIF.ReduceID
	args.WorkerID = WorkerIF.WorkerID

	reply := &DoneReply{}
	reply.Isdone = false

	ok := call("Coordinator.ReportDone", args, reply)
	if ok {
		log.Printf("reply : %v\n", reply.Isdone)
	} else {
		log.Printf("call failed!\n")
	}

}

func Register() int {
	args := &SignInArgs{}
	args.IsSign = true
	reply := &SignInReply{}

	ok := call("Coordinator.SignIn", args, reply)
	if ok {
		log.Printf("Register worker, workerid is: %v\n", reply.WorkerID)
	} else {
		log.Printf("Regitster worker call failed!\n")
	}
	return reply.WorkerID
}

// 循环获取任务
func FetchTask(WIF *WorkerInfo) *FetchReply {

	args := &FetchArgs{}
	args.WorkerID = WIF.WorkerID
	reply := &FetchReply{}
	for {
		ok := call("Coordinator.FetchTask", args, reply)
		if ok {
			if reply.TaskType == TaskNone {
				errors.New("Worker Fetch a error Task, is should not occur")
			} else {
				return reply
			}
		} else {
			log.Printf("Worker Fetch Task func call error!\n")
			os.Exit(1)
		}
	}
}

func CompleteMapTask(NReduce int, task *MapTask, mapf func(string, string) []KeyValue) {
	// 获取到Map任务
	// 对于一个Map任务， 它有一个文件名， 然后需要读取文件。
	// 读取到的文件内容交给map任务去工作得到一个键值对集合。
	// 然后打开文件， 将对应的i的标号与文件句柄进行映射。
	// 然后就将键值对映射到对应下标i的文件中。

	// 1.读取文件
	file, err := os.Open(task.Filename)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open file error")
		defer file.Close()
		return
	}
	content, err := io.ReadAll(file)
	if err != nil {
		log.Fatal("MapWorker read mapfile error")
		defer file.Close()
		return
	}

	// 2.执行map函数
	kvs := mapf(task.Filename, string(content))
	// fmt.Printf("%v\n", len(kvs))
	// 3.对kvs进行分组
	filenameprefix := "mr-Map-" + strconv.Itoa(task.MapID) + "-" + strconv.Itoa(task.GetWorkerID()) + "-Reduce"
	filehandlers := make(map[int]*os.File)

	for i, kv := range kvs {
		idx := ihash(kv.Key) % NReduce
		v, ok := filehandlers[idx]
		if !ok {
			f, err := os.OpenFile(filenameprefix+strconv.Itoa(idx), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
			if err != nil {
				log.Fatal("create file error")
				os.Exit(1)
			}
			filehandlers[idx] = f
			v = f
		}

		line := kv.Key + " " + kv.Value
		if i < len(kvs)-1 {
			line += "\n"
		}

		_, _ = v.WriteString(line)
	}
	for _, file := range filehandlers {
		file.Close()
	}
}

func CompleteReduceTask(NReduce int, task *ReduceTask, reducef func(string, []string) string) {
	// 1. 获取GFS中拿到该Reuduce对应的文件， 并读取
	var files []*os.File

	for mapID := 0; mapID < task.NMap; mapID++ {
		filename := fmt.Sprintf("mr-Map%d-Reduce%d", mapID, task.ReduceID)
		f, err := os.Open(filename)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			log.Fatal("CompleteReduceTask get mr-MapID-ReduceID err")
			os.Exit(1)
		}

		files = append(files, f)
	}
	intermediate := []KeyValue{}

	for _, file := range files {

		scanner := bufio.NewScanner(file)
		for scanner.Scan() {
			line := scanner.Text()
			parts := strings.SplitN(line, " ", 2)
			if len(parts) != 2 {
				log.Printf("skip malformed kv line : %q", line)
				continue
			}
			k, v := parts[0], parts[1]
			intermediate = append(intermediate, KeyValue{k, v})
		}
		file.Close()
	}

	sort.Sort(ByKey(intermediate))
	log.Println("printall keyvalues in memory and sorted")

	// fmt.Printf("begin range---------------------------------\n")
	// 4.打开文件， 并将Reudce函数处理的数据打到文件里面
	res_filename := "mr-out-" + strconv.Itoa(task.GetWorkerID()) + "-" + strconv.Itoa(task.ReduceID)

	res_file, err := os.OpenFile(res_filename, os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		log.Fatal("open result file error")
		return
	}

	i := 0
	for i < len(intermediate) {
		j := i + 1
		for j < len(intermediate) && intermediate[j].Key == intermediate[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, intermediate[k].Value)
		}
		output := reducef(intermediate[i].Key, values)

		// this is the correct format for each line of Reduce output.
		fmt.Fprintf(res_file, "%v %v\n", intermediate[i].Key, output)

		i = j
	}
	res_file.Close()
}

func CompleteTask(fetch_task TaskInterface,
	NReduce int,
	mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	mtask, ok := fetch_task.(*MapTask)
	if ok {
		CompleteMapTask(NReduce, mtask, mapf)
	}
	rtask, ok := fetch_task.(*ReduceTask)
	if ok {
		CompleteReduceTask(NReduce, rtask, reducef)
	}
}

// main/mrworker.go calls this function.

func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {
	f, err := os.OpenFile("debug.log", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		panic(err)
	}
	log.SetOutput(f)

	workerid := Register()
	WorkerIF := &WorkerInfo{}
	WorkerIF.WorkerID = workerid

	for {
		// 1.从rpc中获取任务
		reply := FetchTask(WorkerIF)

		// 2.获取到任务之后， 就开始处理， 判断是MapTask，还是Reduce。
		if reply.TaskType == TaskMap {
			//补充workerIF
			WorkerIF.TaskType = TaskMap
			WorkerIF.MapID = reply.MapId

			//构建MapTask
			maptask := &MapTask{}
			maptask.SetType(TaskMap)
			maptask.SetWorkerID(workerid)
			maptask.SetState(TaskInProgress)
			maptask.Filename = reply.Filename
			maptask.MapID = reply.MapId
			maptask.NReduce = reply.NReduce

			//执行Map任务
			CompleteTask(maptask, reply.NReduce, mapf, reducef)
			// 3.结束任务
			Done(WorkerIF)
		} else if reply.TaskType == TaskReduce {
			//补充workerIF
			WorkerIF.TaskType = TaskReduce
			WorkerIF.ReduceID = reply.ReduceID

			//构建ReduceTask
			reducetask := &ReduceTask{}
			reducetask.SetType(TaskReduce)
			reducetask.SetWorkerID(workerid)
			reducetask.SetState(TaskInProgress)
			reducetask.ReduceID = reply.ReduceID
			reducetask.NMap = reply.NMap

			//执行Reduce任务
			CompleteTask(reducetask, reply.NReduce, mapf, reducef)

			// 3.结束任务
			Done(WorkerIF)
		} else if reply.TaskType == TaskWait {

		} else if reply.TaskType == TaskExit {
			break
		} else {
			errors.New("Fetch a TaskNone")
		}
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.

func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
