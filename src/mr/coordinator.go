package mr

import "log"
import "net"
import "os"
import "net/rpc"
import "net/http"
import "time"
import "sync"


type taskState int

const (
	taskNotStarted taskState = iota
	taskOngoing
	taskFinished
)

type taskMeta struct {
	state     taskState
	startTime time.Time
}

type Coordinator struct {
	mu sync.Mutex

	files   []string
	nReduce int
	nMap    int

	phase string // "map", "reduce", "done"

	mapTasks    []taskMeta
	reduceTasks []taskMeta
}

// Your code here -- RPC handlers for the worker to call.
func (c *Coordinator) RequestTask(args *RequestTaskArgs, reply *RequestTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.phase == "done" {
		reply.TaskType = TaskExit
		return nil
	}

	if c.phase == "map" {
		for i := 0; i < c.nMap; i++ {
			if c.mapTasks[i].state == taskNotStarted {
				c.mapTasks[i].state = taskOngoing
				c.mapTasks[i].startTime = time.Now()
				reply.TaskType = TaskMap
				reply.FileName = c.files[i]
				reply.TaskNumber = i
				reply.NReduce = c.nReduce
				reply.NMap = c.nMap
				return nil
			}
		}
		inProgress := false
		for i := 0; i < c.nMap; i++ {
			if c.mapTasks[i].state == taskOngoing {
				inProgress = true
				break
			}
		}
		if inProgress {
			reply.TaskType = TaskWait
			return nil
		}
		c.phase = "reduce"
	}

	if c.phase == "reduce" {
		for i := 0; i < c.nReduce; i++ {
			if c.reduceTasks[i].state == taskNotStarted {
				c.reduceTasks[i].state = taskOngoing
				c.reduceTasks[i].startTime = time.Now()
				reply.TaskType = TaskReduce
				reply.TaskNumber = i
				reply.NMap = c.nMap
				reply.NReduce = c.nReduce
				return nil
			}
		}
		inProgress := false
		for i := 0; i < c.nReduce; i++ {
			if c.reduceTasks[i].state == taskOngoing {
				inProgress = true
				break
			}
		}
		if inProgress {
			reply.TaskType = TaskWait
			return nil
		}
		c.phase = "done"
		reply.TaskType = TaskExit
		return nil
	}

	reply.TaskType = TaskWait
	return nil
}


func (c *Coordinator) SubmitTask(args *SubmitTaskArgs, reply *SubmitTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if args.TaskType == TaskMap {
		if args.TaskNumber >= 0 && args.TaskNumber < len(c.mapTasks) {
			if c.mapTasks[args.TaskNumber].state == taskOngoing {
				c.mapTasks[args.TaskNumber].state = taskFinished
			}
		}
	} else if args.TaskType == TaskReduce {
		if args.TaskNumber >= 0 && args.TaskNumber < len(c.reduceTasks) {
			if c.reduceTasks[args.TaskNumber].state == taskOngoing {
				c.reduceTasks[args.TaskNumber].state = taskFinished
			}
		}
	}

	reply.SUCCESS = true
	return nil
}

//
// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
//
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}


//
// start a thread that listens for RPCs from worker.go
//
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

//
// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
//
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.phase == "done"
}

//
// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
//
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{}
	c.files = files
	c.nReduce = nReduce
	c.nMap = len(files)
	c.phase = "map"

	c.mapTasks = make([]taskMeta, c.nMap)
	for i := 0; i < c.nMap; i++ {
		c.mapTasks[i] = taskMeta{state: taskNotStarted}
	}
	c.reduceTasks = make([]taskMeta, c.nReduce)
	for i := 0; i < c.nReduce; i++ {
		c.reduceTasks[i] = taskMeta{state: taskNotStarted}
	}

	go func() {
		for {
			time.Sleep(time.Second * 2)
			c.mu.Lock()
			if c.phase == "done" {
				c.mu.Unlock()
				return
			}
			now := time.Now()
			// map timeouts
			if c.phase == "map" {
				for i := 0; i < c.nMap; i++ {
					if c.mapTasks[i].state == taskOngoing {
						if now.Sub(c.mapTasks[i].startTime) > time.Second*10 {
							c.mapTasks[i].state = taskNotStarted
						}
					}
				}
			}
			// reduce timeouts
			if c.phase == "reduce" {
				for i := 0; i < c.nReduce; i++ {
					if c.reduceTasks[i].state == taskOngoing {
						if now.Sub(c.reduceTasks[i].startTime) > time.Second*10 {
							c.reduceTasks[i].state = taskNotStarted
						}
					}
				}
			}
			c.mu.Unlock()
		}
	}()

	c.server()
	return &c
}
