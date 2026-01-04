package kvraft

import (
	"bytes"
	"sync/atomic"
	"sync"
	"fmt"

	"6.5840/kvraft1/rsm"
	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/tester1"

)

type KVServer struct {
	me   int
	dead int32 // set by Kill()
	rsm  *rsm.RSM

	// Your definitions here.
	kvMap map[string]ValueVersion
	lastApplied map[int64]LastOp
	mu      sync.Mutex
}

type LastOp struct {
	Seq   int
	Reply any // Cache the reply to return for retries
}

type ValueVersion struct {
	Value string
	Version rpc.Tversion
}

type Command struct {
	// TODO CAPS MAY NEEDED ?
	Operation string	// get or put
	Key string
	Value string
	Version rpc.Tversion
	ClientId int64
	Seq int
}

// To type-cast req to the right type, take a look at Go's type switches or type
// assertions below:
//
// https://go.dev/tour/methods/16
// https://go.dev/tour/methods/15
func (kv *KVServer) DoOp(req any) any {
	// Your code here
	kv.mu.Lock()
	defer kv.mu.Unlock()

	cmd := req.(Command)
	// locking may need here or is it handled in rsm?

	if op, ok := kv.lastApplied[cmd.ClientId]; ok && op.Seq == cmd.Seq {

		// fmt.Println(kv.lastApplied)
		// fmt.Println(op)
		// fmt.Println(op.Seq)
		fmt.Print()
		return op.Reply
	}
	// if op, ok := kv.lastApplied[cmd.ClientId]; ok && op.Seq > cmd.Seq {
	//    return nil
	//   }

	var result any

	if cmd.Operation == "get" {
		val, ok := kv.kvMap[cmd.Key]
		if ok {
			result = rpc.GetReply {
				Value: val.Value,
				Version: val.Version, // ?????????????
				Err: rpc.OK,
			}
		} else {
			result = rpc.GetReply {
				Value: "",
				Version: 0, // ?????????????
				Err: rpc.ErrNoKey,
			}
		}
	} else if cmd.Operation == "put" {
		// TODO VERSION CHECK !!!!!!!!!!!!!!!!!
		current, exists := kv.kvMap[cmd.Key]
		if !exists || current.Version == cmd.Version {
			kv.kvMap[cmd.Key] = ValueVersion{
				Value:   cmd.Value,
				Version: cmd.Version + 1, // Or logic based on your spec
			}
			result = rpc.PutReply{Err: rpc.OK}
		} else {
			result = rpc.PutReply{Err: rpc.ErrVersion}
		}
	}

	// ???????
	kv.lastApplied[cmd.ClientId] = LastOp{
		Seq:   cmd.Seq,
		Reply: result,
	}

	return result
}

func (kv *KVServer) Snapshot() []byte {
	// Your code here
	kv.mu.Lock()
	defer kv.mu.Unlock()
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(kv.kvMap)
	e.Encode(kv.lastApplied)
	return w.Bytes()
}

func (kv *KVServer) Restore(data []byte) {
	// Your code here
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var kvMap map[string]ValueVersion
	var lastApplied map[int64]LastOp
	if d.Decode(&kvMap) != nil ||
		d.Decode(&lastApplied) != nil {
		fmt.Println("KVSERVER RESTORE FAILED")
	} else {
		kv.mu.Lock()
		defer kv.mu.Unlock()
		kv.kvMap = kvMap
		kv.lastApplied = lastApplied
	}
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	// Your code here. Use kv.rsm.Submit() to submit args
	// You can use go's type casts to turn the any return value
	// of Submit() into a GetReply: rep.(rpc.GetReply)
	cmd := Command {
		Operation: "get",
		Key: args.Key,
		Value: "",
		ClientId:  args.Cid,
		Seq:       args.Seq,
	}
	err, submitReply := kv.rsm.Submit(cmd)
	if err == rpc.ErrWrongLeader {
		reply.Err = rpc.ErrWrongLeader
		return
	}
	getReply := submitReply.(rpc.GetReply)

	reply.Value = getReply.Value
	reply.Version = getReply.Version
	reply.Err = getReply.Err
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	// Your code here. Use kv.rsm.Submit() to submit args
	// You can use go's type casts to turn the any return value
	// of Submit() into a PutReply: rep.(rpc.PutReply)
	cmd := Command {
		Operation: "put",
		Key: args.Key,
		Value: args.Value,
		Version: args.Version,
		ClientId:  args.Cid,
		Seq:       args.Seq,
	}
	err, submitReply := kv.rsm.Submit(cmd)
	if err == rpc.ErrWrongLeader {
		reply.Err = rpc.ErrWrongLeader
		return
	}
	res := submitReply.(rpc.PutReply)
	reply.Err = res.Err
}

// the tester calls Kill() when a KVServer instance won't
// be needed again. for your convenience, we supply
// code to set rf.dead (without needing a lock),
// and a killed() method to test rf.dead in
// long-running loops. you can also add your own
// code to Kill(). you're not required to do anything
// about this, but it may be convenient (for example)
// to suppress debug output from a Kill()ed instance.
func (kv *KVServer) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
	// Your code here, if desired.
}

func (kv *KVServer) killed() bool {
	z := atomic.LoadInt32(&kv.dead)
	return z == 1
}

// StartKVServer() and MakeRSM() must return quickly, so they should
// start goroutines for any long-running work.
func StartKVServer(servers []*labrpc.ClientEnd, gid tester.Tgid, me int, persister *tester.Persister, maxraftstate int) []tester.IService {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(rsm.Op{})
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})
	labgob.Register(rpc.PutReply{})
	labgob.Register(rpc.GetReply{})
	labgob.Register(Command{})
	labgob.Register(ValueVersion{})
	labgob.Register(LastOp{})

	kv := &KVServer{
		me: me, 
		kvMap: make(map[string]ValueVersion),
		lastApplied: make(map[int64]LastOp),
	}


	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)
	// You may need initialization code here.
	return []tester.IService{kv, kv.rsm.Raft()}
}
