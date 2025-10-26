package raft

// The file raftapi/raft.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// Make() creates a new raft peer that implements the raft interface.

import (
	//	"bytes"
	// "fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	//	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	"6.5840/tester1"
)

type LogEntry struct {}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	dead      int32               // set by Kill()

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.

	state         string       // "follower", "candidate", "leader"
	lastHeartbeat   time.Time		// last time valid heartbeat
	votesReceived int

	// persistent states
	currentTerm int
	votedFor    int				// -1 for null
	log         []LogEntry		   	// only terms for now (3A), indexting starts at 1

	// volatile states
	commitIndex int				// highest log committed
	lastApplied int				// highest applied to state machine

	// volatile leader-only
	nextIndex   []int			// for each follower, next log index to send
	matchIndex  []int			// highest log entry that we know was replicated to that server
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	var term int = rf.currentTerm
	var isleader bool = (rf.state == "leader")

	return term, isleader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (3C).
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// raftstate := w.Bytes()
	// rf.persister.Save(raftstate, nil)
}


// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (3C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}


// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).

}


// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term			int
	CandidateId		int
	LastLogIndex	int
	LastLogTerm		int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term			int
	VoteGranted		bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	rf.mu.Lock()
    defer rf.mu.Unlock()

	if args.Term > rf.currentTerm {
        rf.currentTerm = args.Term
        rf.votedFor = -1
        rf.state = "follower"
		rf.votesReceived = 0
    }

	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		reply.VoteGranted = false
	} else if rf.votedFor == -1 || rf.votedFor == args.CandidateId {	// also check logs in 3B
		rf.votedFor = args.CandidateId
		reply.VoteGranted = true
		rf.lastHeartbeat = time.Now()
	} else {
		reply.VoteGranted = false
	}
}

// AppendEntries RPC
type AppendEntriesArgs struct {
	Term			int
	LeaderId        int
	PrevLogIndex    int
	PrevLogTerm     int
	Entries		    []LogEntry
	LeaderCommit    int
}

type AppendEntriesReply struct {
	Term			int
	Success			bool
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
    defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}
	// log checks for 3B

	if args.Term >= rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.state = "follower"
		rf.votesReceived = 0
	}
	reply.Term = rf.currentTerm
	reply.Success = true
	rf.lastHeartbeat = time.Now()
}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}


// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. even if the Raft instance has been killed,
// this function should return gracefully.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	// Your code here (3B).


	return index, term, isLeader
}

// the tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. your code can use killed() to
// check whether Kill() has been called. the use of atomic avoids the
// need for a lock.
//
// the issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

func (rf *Raft) ticker() {
	for rf.killed() == false {
		// Your code here (3A)
		// Check if a leader election should be started.
		rf.mu.Lock()
        state := rf.state
        lastHeartbeat := rf.lastHeartbeat
        rf.mu.Unlock()

		electionTimeout := 1000 + (rand.Int63() % 150)
		timePassed := time.Since(lastHeartbeat)
		if state != "leader" && timePassed > time.Duration(electionTimeout)*time.Millisecond {
			go rf.holdElection()
		}
		// pause for a random amount of time between 50 and 350
		// milliseconds.
		ms := 50 + (rand.Int63() % 300)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

func (rf *Raft) heartbeat() {
	for rf.killed() == false {
		rf.mu.Lock()        
		if rf.state != "leader" {
            rf.mu.Unlock()
            return
        }
        currentTerm := rf.currentTerm
		commitIndex := rf.commitIndex
        rf.mu.Unlock()

		for peerId := range rf.peers {
			if peerId == rf.me {
				continue
			}
			args := AppendEntriesArgs {
				Term: currentTerm,
				LeaderId: rf.me, 
				PrevLogIndex: -1, 
				PrevLogTerm: -1,
				Entries: []LogEntry{},
				LeaderCommit: commitIndex,
			}
			reply := AppendEntriesReply {
				Success: false,
			}
			go func(peerId int) {
				// ok := rf.peers[server].Call("Raft.AppendEntries", &args, &reply)
				rf.peers[peerId].Call("Raft.AppendEntries", &args, &reply)
				// handle success/failure for 3B
			}(peerId)
		}

		ms := 100 + (rand.Int63() % 50)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

func (rf *Raft) holdElection() {
    rf.mu.Lock()
    rf.state = "candidate"
    rf.currentTerm+=1
    term := rf.currentTerm
    rf.votedFor = rf.me
    rf.votesReceived = 1 // voted for self
	rf.lastHeartbeat = time.Now()
	loglen := len(rf.log) - 1
    rf.mu.Unlock()


    for peerId := range rf.peers {
        if peerId == rf.me {
            continue
        }

		args := RequestVoteArgs{
			Term:         term,
			CandidateId:  rf.me,
			LastLogIndex: loglen,
			LastLogTerm:  0,
		}
		go func(peerId int) {
			var reply RequestVoteReply
			ok := rf.peers[peerId].Call("Raft.RequestVote", &args, &reply)
			if ok {
				rf.handleVoteReply(&reply)
			}
		}(peerId)
    }
}

func (rf *Raft) handleVoteReply(reply *RequestVoteReply) {
    rf.mu.Lock()
    defer rf.mu.Unlock()

    // Ignore stale replies from past terms
    if reply.Term < rf.currentTerm {
        return
    }

    // Step down if we discover a higher term
    if reply.Term > rf.currentTerm {
        rf.currentTerm = reply.Term
        rf.state = "follower"
        rf.votedFor = -1
        return
    }

    // Count votes only if we're still a candidate in this term
    if rf.state != "candidate" {
        return
    }

    if reply.VoteGranted {
        rf.votesReceived++
        if rf.votesReceived > len(rf.peers)/2 && rf.state == "candidate" {
            // Won the election!
            rf.state = "leader"
            rf.votedFor = -1
            go rf.heartbeat()
        }
    }
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	// Your initialization code here (3A, 3B, 3C).

	rf.state = "follower"

	rf.currentTerm = 0
	rf.votedFor = -1
	rf.votesReceived = 0
	rf.log = make([]LogEntry, 1)				// to be changed to log entry struct, index 0 is dummy

	rf.commitIndex = 0
	rf.lastApplied = 0

	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))
	rf.lastHeartbeat = time.Now()
	
	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()
	// go rf.heartbeat()


	return rf
}
