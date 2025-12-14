package mr

import (
	"bufio"
	"fmt"
	"hash/fnv"
	"log"
	"net/rpc"
	"os"
	"strconv"
	"strings"
)

// Map functions return a slice of KeyValue.

type KeyValue struct {
	Key   string
	Value string
}

type WorkerInfo struct {
	Task TaskInterface

	WorkerID int
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.

func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

func Done(fetch_task TaskInterface, WorkerIF *WorkerInfo) {
	args := &DoneArgs{}
	args.Task = fetch_task
	reply := &DoneReply{}
	reply.Isdone = false

	ok := call("Coordinator.ReportDone", args, reply)
	if ok {
		fmt.Printf("reply : %v\n", reply.Isdone)
	} else {
		fmt.Printf("call failed!\n")
	}

}

func Register() int {
	args := &SignInArgs{}
	args.IsSign = true
	reply := &SignInReply{}

	ok := call("Coordinator.SignIn", args, reply)
	if ok {
		fmt.Printf("Register worker, workerid is: %v\n", reply.WorkerID)
	} else {
		fmt.Printf("Regitster worker call failed!\n")
	}
	return reply.WorkerID
}

// 循环获取任务
func FetchTask(WIF *WorkerInfo) TaskInterface {
	var fetch_task TaskInterface
	args := &FetchArgs{}
	args.WorkerIF = WIF
	reply := &FetchReply{}
	reply.Task = fetch_task
	for {
		ok := call("Coordinator.FetchTask", args, reply)
		if ok {
			fmt.Printf("FetchTask , Taskid is : %v\n", reply.Task.GetTaskID())
		} else {
			fmt.Printf("FetchTask call failed!\n")
		}

		if fetch_task != nil {
			break
		}
	}
	return fetch_task
}

func CompleteMapTask(task *MapTask, mapf func(string, string) []KeyValue) {
	// 获取到Map任务
	// 对于一个Map任务， 它有一个文件名， 然后需要读取文件。
	// 读取到的文件内容交给map任务去工作得到一个键值对集合。
	// 然后打开文件， 将对应的i的标号与文件句柄进行映射。
	// 然后就将键值对映射到对应下标i的文件中。

	// 1.读取文件
	file, err := os.Open(task.filename)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open file error")
		defer file.Close()
		return
	}
	var content string
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		content += line
	}
	if err = scanner.Err(); err != nil {
		log.Fatal("scanner input file error")
		defer file.Close()
		return
	}

	// 2.执行map函数
	kvs := mapf(task.filename, content)

	// 3.对kvs进行分组
	var filehandlers map[int]*os.File
	for _, kv := range kvs {
		idx := ihash(kv.Key)
		if _, ok := filehandlers[idx]; ok {
			break
		}
		tmp_filename := "Reduce" + strconv.Itoa(idx)
		tmp_file, err := os.Open(tmp_filename)
		if err != nil {
			log.Fatal("open files error that the file is save kvs in MapTask")
			return
		}
		filehandlers[idx] = tmp_file
		task.ReduceAddr[idx] = tmp_filename
	}

	for _, kv := range kvs {
		idx := ihash(kv.Key)
		tmp_file := filehandlers[idx]
		tmp_file.Write([]byte(kv.Value))
	}
}

func CompleteReduceTask(task *ReduceTask, reducef func(string, []string) string) {
	// 1. 获取GFS中拿到该Reuduce对应的文件， 并读取
	filename := "Reduce" + strconv.Itoa(task.ReduceID)

	file, err := os.Open(filename)
	if err != nil {
		log.Fatal("reduce open file error")
		return
	}

	var content string

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		content += line
	}

	// 2. 将读取到的数据都解析成kv对
	lines := strings.Split(content, "\n")
	var KVs map[string][]string
	for _, kv := range lines {
		k_v := strings.Split(kv, " ")
		k := k_v[0]
		v := k_v[1]
		KVs[k] = append(KVs[k], v)
	}

	// 4.打开文件， 并将Reudce函数处理的数据打到文件里面
	res_filename := "ResResult" + strconv.Itoa(task.ReduceID)

	res_file, err := os.Open(res_filename)
	if err != nil {
		log.Fatal("open result file error")
		return
	}
	for k, Vs := range KVs {
		res := reducef(k, Vs)
		res_file.Write([]byte(res))
	}

	//将输出文件保存到reduce任务中
	task.OutPutFileName = res_filename
}

func CompleteTask(fetch_task TaskInterface,
	mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	mtask, ok := fetch_task.(*MapTask)
	if ok {
		CompleteMapTask(mtask, mapf)
	}
	rtask, ok := fetch_task.(*ReduceTask)
	if ok {
		CompleteReduceTask(rtask, reducef)
	}
}

// main/mrworker.go calls this function.

func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	workerid := Register()
	WorkerIF := &WorkerInfo{}
	WorkerIF.WorkerID = workerid
	WorkerIF.Task.SetWorkerID(workerid)

	for {
		// 1.获取任务
		fetch_task := FetchTask(WorkerIF)

		// 2.获取到任务之后， 就开始处理， 判断是MapTask，还是Reduce。
		CompleteTask(fetch_task, mapf, reducef)

		// 3.结束任务
		Done(fetch_task, WorkerIF)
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
