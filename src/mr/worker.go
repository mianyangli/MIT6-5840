package mr

import (
	"bufio"
	"fmt"
	"hash/fnv"
	"log"
	"net/rpc"
	"os"
	"plugin"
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

	WorkerID   int
	WorkerAddr string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.

func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

func DoneInMapTask(task *MapTask) {
	task.SetState(TaskCompleted)

}
func DoneInReduceTask(task *ReduceTask) {

}

func Done(fetch_task TaskInterface) {
	mtask, ok := fetch_task.(*MapTask)
	if ok {
		DoneInMapTask(mtask)
	}
	rtask, ok := fetch_task.(*ReduceTask)
	if ok {
		DoneInReduceTask(rtask)
	}
}

// 循环获取任务
func FetchTask() TaskInterface {
	var fetch_task TaskInterface
	for {
		fetch_task = FetchTask()
		if fetch_task != nil {
			break
		}
	}
	return fetch_task
}

func CompleteMapTask(task *MapTask) {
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
	fc, err := plugin.Open("wc.go")
	if err != nil {
		log.Fatal("Open wc.go file error")
		return
	}
	xmapf, err := fc.Lookup("Map")
	if err != nil {
		log.Fatal("get wc.go Map error")
	}
	mapf := xmapf.(func(string, string) []KeyValue)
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

func CompleteReduceTask(task *ReduceTask) {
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
	lines := strings.Split(content, "\n")
	var KVs map[string][]string
	for _, kv := range lines {
		k_v := strings.Split(kv, " ")
		k := k_v[0]
		v := k_v[1]
		KVs[k] = append(KVs[k], v)
	}

	fc, err := plugin.Open("wc.go")
	if err != nil {
		log.Fatal("open wc.go error")
		return
	}
	xreducef, err := fc.Lookup("Reduce")
	if err != nil {
		log.Fatal("get xreducef error")
		return
	}

	reducef := xreducef.(func(string, []string) string)

	res_filename := "Result" + strconv.Itoa(task.ReduceID)
	res_file, err := os.Open(res_filename)
	if err != nil {
		log.Fatal("open result file error")
		return
	}
	for k, Vs := range KVs {
		res := reducef(k, Vs)
		res_file.Write([]byte(res))
	}
}

func CompleteTask(fetch_task TaskInterface) {

	mtask, ok := fetch_task.(*MapTask)
	if ok {
		CompleteMapTask(mtask)
	}
	rtask, ok := fetch_task.(*ReduceTask)
	if ok {
		CompleteReduceTask(rtask)
	}
}

// main/mrworker.go calls this function.

func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	for {
		// 1.循环获取任务
		fetch_task := FetchTask()

		// 2.获取到任务之后， 就开始处理， 判断是MapTask，还是Reduce。
		CompleteTask(fetch_task)

		// 3.结束任务
		Done(fetch_task)
	}
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.

func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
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
