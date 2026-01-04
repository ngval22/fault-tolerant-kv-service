package rsm

import (
	"sync"

	"6.5840/kvsrv1/rpc"
	"6.5840/labrpc"
	"6.5840/raft1"
	"6.5840/raftapi"
	"6.5840/tester1"
	"github.com/google/uuid"
	"time"
	// "fmt"
)

var useRaftStateMachine bool // to plug in another raft besided raft1


type Op struct {
	// Your definitions here.
	// Field names must start with capital letters,
	// otherwise RPC will break.
	Request any
	UniqueId uuid.UUID
}

type waitKey struct {
    index int
    term  int
}

type ReaderReturn struct{
	result any
	id uuid.UUID
	term int
}

// A server (i.e., ../server.go) that wants to replicate itself calls
// MakeRSM and must implement the StateMachine interface.  This
// interface allows the rsm package to interact with the server for
// server-specific operations: the server must implement DoOp to
// execute an operation (e.g., a Get or Put request), and
// Snapshot/Restore to snapshot and restore the server's state.
type StateMachine interface {
	DoOp(any) any
	Snapshot() []byte
	Restore([]byte)
}

type RSM struct {
	mu           sync.Mutex
	me           int
	rf           raftapi.Raft
	applyCh      chan raftapi.ApplyMsg
	maxraftstate int // snapshot if log grows this big
	sm           StateMachine
	// Your definitions here.
	opsWaiting map[waitKey]chan ReaderReturn
	done       chan struct{}
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant key/value service.
//
// me is the index of the current server in servers[].
//
// the k/v server should store snapshots through the underlying Raft
// implementation, which should call persister.SaveStateAndSnapshot() to
// atomically save the Raft state along with the snapshot.
// The RSM should snapshot when Raft's saved state exceeds maxraftstate bytes,
// in order to allow Raft to garbage-collect its log. if maxraftstate is -1,
// you don't need to snapshot.
//
// MakeRSM() must return quickly, so it should start goroutines for
// any long-running work.
func MakeRSM(servers []*labrpc.ClientEnd, me int, persister *tester.Persister, maxraftstate int, sm StateMachine) *RSM {
	rsm := &RSM{
		me:           me,
		maxraftstate: maxraftstate,
		applyCh:      make(chan raftapi.ApplyMsg),
		sm:           sm,
		opsWaiting: make(map[waitKey]chan ReaderReturn),
		done:       make(chan struct{}),
	}
	if !useRaftStateMachine {
		rsm.rf = raft.Make(servers, me, persister, rsm.applyCh)
	}

	// restore from snapshot
	snapshot := persister.ReadSnapshot()
	if len(snapshot) > 0 {
		rsm.sm.Restore(snapshot)
	}

	go rsm.ReaderRoutine()
	return rsm
}

func (rsm *RSM) Raft() raftapi.Raft {
	return rsm.rf
}


func (rsm *RSM) ReaderRoutine() {
	// read from channel applyCh, message by message
	for message := range rsm.applyCh {
		// found valid commited log
		if message.CommandValid {
			// apply to state machine / DoOp
			op := message.Command.(Op)
			opId := op.UniqueId

			rsm.mu.Lock()
			result := rsm.sm.DoOp(op.Request)
			currentTerm, isLeader := rsm.rf.GetState()
			key := waitKey{
				index: message.CommandIndex,
				term:  message.CommandTerm,
			}
			channel, found := rsm.opsWaiting[key]
			rsm.mu.Unlock()
			if found && isLeader && currentTerm == message.CommandTerm {
				readerPair := ReaderReturn {
					result: result,
					id: opId,
					term: message.CommandTerm,
				}
				select {
				case channel <- readerPair:
				default:
				}
			}

			if rsm.maxraftstate != -1 && rsm.rf.PersistBytes() >= rsm.maxraftstate {
				snapshot := rsm.sm.Snapshot()
				rsm.rf.Snapshot(message.CommandIndex, snapshot)
			}
		} else if message.SnapshotValid {
			rsm.mu.Lock()
			rsm.sm.Restore(message.Snapshot)
			rsm.mu.Unlock()
		}
	}
	close(rsm.done)
}


// Submit a command to Raft, and wait for it to be committed.  It
// should return ErrWrongLeader if client should find new leader and
// try again.
func (rsm *RSM) Submit(req any) (rpc.Err, any) {

	// Submit creates an Op structure to run a command through Raft;
	// for example: op := Op{Me: rsm.me, Id: id, Req: req}, where req
	// is the argument to Submit and id is a unique id for the op.

	// your code here

	// create op struct instance
	op := Op { 
		Request: req, 
		UniqueId: uuid.New(),
	}

	// call raft.start() with that instance, check for wrong leader err and act accordingly.
	idx, term, isLeader := rsm.rf.Start(op)
	if !isLeader {
		return rpc.ErrWrongLeader, nil
	}

	readerChan := make(chan ReaderReturn, 1)

	key := waitKey{idx, term}
	rsm.mu.Lock()
	rsm.opsWaiting[key] = readerChan
	rsm.mu.Unlock()

	defer func() {
        rsm.mu.Lock()
        delete(rsm.opsWaiting, key)
        rsm.mu.Unlock()
    }()

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	timeout := time.After(8 * time.Second)

	for {
		select {
		case res := <-readerChan:
			if res.id == op.UniqueId && res.term == term {
				return rpc.OK, res.result
			}
			return rpc.ErrWrongLeader, nil

		case <-rsm.done:
			return rpc.ErrWrongLeader, nil

		case <-timeout:
			return rpc.ErrWrongLeader, nil

		case <-ticker.C:
			_, stillLeader := rsm.rf.GetState()
			if !stillLeader {
				return rpc.ErrWrongLeader, nil
			}
		}
	}
}
