package mr

import (
	"bufio"
	"fmt"
	"hash/fnv"
	"log"
	"net/rpc"
	"os"
	"plugin"

	"6.5840/mr"
)

// Map functions return a slice of KeyValue.

type KeyValue struct {
	Key   string
	Value string
}

type WorkerInfo struct {
	worker_id   int
	worker_addr int
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.

func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// main/mrworker.go calls this function.

func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	//1. 循环获取任务
	var fetch_task TaskInterface
	for {
		fetch_task = FetchTask()
		if fetch_task != nil {
			break
		}
	}

	//2. 获取到任务之后， 就开始处理， 判断是MapTask，还是Reduce。
	task, ok := fetch_task.(*MapTask)
	if ok {
		//获取到Map任务
		//对于一个Map任务， 它有一个文件名， 然后需要读取文件。
		//读取到的文件内容交给map任务去工作得到一个键值对集合。
		//然后打开文件， 将对应的i的标号与文件句柄进行映射。
		//然后就将键值对映射到对应下标i的文件中。

		//1.读取文件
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
			log.Fatal("scanner file error")
			defer file.Close()
			return
		}
		//执行map函数
		fc, err := plugin.Open("wc.go")
		if err != nil {
			log.Fatal("Openfile error")
			return
		}
		xmapf, err := fc.Lookup("Map")
		if err != nil {
			log.Fatal("open file error")
		}
		mapf := xmapf.(func(string, string) []mr.KeyValue)
		kvs := mapf(task.filename, content)
		var filehandlers []*os.File
		for _, kv := range kvs {
		}

	} else {
		//获取到Reduce任务

	}

	// Your worker implementation here.

	// uncomment to send the Example RPC to the coordinator.
	// CallExample()

}

// 循环获取任务
func FetchTask() TaskInterface {
	return nil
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
