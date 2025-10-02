package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import "os"
import "strconv"

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.
const (
	TaskMap = iota
	TaskReduce
	TaskWait
	TaskExit
)

type RequestTaskArgs struct {
}

type RequestTaskReply struct {
	TaskType int
	FileName string
	TaskNumber int
	NReduce int
	NMap int
}


type SubmitTaskArgs struct {
	TaskType int
	TaskNumber int
}

type SubmitTaskReply struct {
	SUCCESS bool
}

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
