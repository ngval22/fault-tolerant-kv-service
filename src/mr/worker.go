package mr

import "fmt"
import "log"
import "net/rpc"
import "hash/fnv"
import "encoding/json"
import "io"
import "io/ioutil"
import "os"
import "sort"
import "time"


//
// Map functions return a slice of KeyValue.
//
type KeyValue struct {
	Key   string
	Value string
}

//
// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
//
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}


//
// main/mrworker.go calls this function.
//
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	for {
		// Ask coordinator for a task
		req := RequestTaskArgs{}
		reply := RequestTaskReply{}
		success := call("Coordinator.RequestTask", &req, &reply)
		if !success {
			return
		}

		switch reply.TaskType {
		case TaskMap:
			doMapTask(reply.TaskNumber, reply.FileName, reply.NReduce, mapf)
			sub := SubmitTaskArgs{TaskType: TaskMap, TaskNumber: reply.TaskNumber}
			sr := SubmitTaskReply{}
			call("Coordinator.SubmitTask", &sub, &sr)

		case TaskReduce:
			doReduceTask(reply.TaskNumber, reply.NMap, reply.NReduce, reducef)
			sub := SubmitTaskArgs{TaskType: TaskReduce, TaskNumber: reply.TaskNumber}
			sr := SubmitTaskReply{}
			call("Coordinator.SubmitTask", &sub, &sr)

		case TaskWait:
			time.Sleep(500 * time.Millisecond)
		case TaskExit:
			return
		default:
			time.Sleep(500 * time.Millisecond)
		}
	}
}

func doMapTask(mapTaskNumber int, filename string, nReduce int, mapf func(string, string) []KeyValue) {
	file, err := os.Open(filename)
	if err != nil {
		log.Printf("cannot open %v", filename)
		return
	}
	content, err := ioutil.ReadAll(file)
	if err != nil {
		log.Printf("cannot read %v", filename)
		file.Close()
		return
	}
	file.Close()

	kva := mapf(filename, string(content))

	encoders := make([]*json.Encoder, nReduce)
	tmpFiles := make([]*os.File, nReduce)
	for r := 0; r < nReduce; r++ {
		tmp, err := ioutil.TempFile(".", "mr-tmp-*")
		if err != nil {
			log.Fatalf("cannot create temp file: %v", err)
		}
		tmpFiles[r] = tmp
		encoders[r] = json.NewEncoder(tmp)
	}

	for _, kv := range kva {
		idx := ihash(kv.Key) % nReduce
		err := encoders[idx].Encode(&kv)
		if err != nil {
			log.Printf("encode error: %v", err)
		}
	}

	for r := 0; r < nReduce; r++ {
		tmpFiles[r].Close()
		name := fmt.Sprintf("mr-%d-%d", mapTaskNumber, r)
		err := os.Rename(tmpFiles[r].Name(), name)
		if err != nil {
			os.Rename(tmpFiles[r].Name(), name)
		}
	}
}

func doReduceTask(reduceTaskNumber int, nMap int, nReduce int, reducef func(string, []string) string) {
	var kva []KeyValue
	for m := 0; m < nMap; m++ {
		name := fmt.Sprintf("mr-%d-%d", m, reduceTaskNumber)
		f, err := os.Open(name)
		if err != nil {
			continue
		}
		dec := json.NewDecoder(f)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				if err == io.EOF {
					break
				}
				break
			}
			kva = append(kva, kv)
		}
		f.Close()
	}

	sort.Slice(kva, func(i, j int) bool {
		return kva[i].Key < kva[j].Key
	})

	onameTmp, err := ioutil.TempFile(".", "mr-out-tmp-*")
	if err != nil {
		log.Fatalf("cannot create reduce temp file: %v", err)
	}

	i := 0
	for i < len(kva) {
		j := i + 1
		values := []string{kva[i].Value}
		for j < len(kva) && kva[j].Key == kva[i].Key {
			values = append(values, kva[j].Value)
			j++
		}
		output := reducef(kva[i].Key, values)

		fmt.Fprintf(onameTmp, "%v %v\n", kva[i].Key, output)

		i = j
	}

	onameTmp.Close()
	finalName := fmt.Sprintf("mr-out-%d", reduceTaskNumber)
	os.Rename(onameTmp.Name(), finalName)
}

//
// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
//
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

//
// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
//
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
