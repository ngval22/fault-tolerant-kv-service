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

type LogEntry struct {
	Term    int         // term when log entry was received
	Command interface{} // command for the state machine
}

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

	state         string      // "follower", "candidate", "leader"
	lastHeartbeat time.Time   // last time valid heartbeat
	votesReceived int
	applyCh       chan raftapi.ApplyMsg 

	// persistent states
	currentTerm int
	votedFor    int        // -1 for null
	log         []LogEntry 

	// volatile states
	commitIndex int // highest log committed
	lastApplied int // highest applied to state machine

	// volatile leader-only
	nextIndex  []int // for each follower, next log index to send
	matchIndex []int // highest log entry that we know was replicated to that server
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
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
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

// 3B: ADDED Helper function to check if candidate's log is at least as up-to-date
func (rf *Raft) isLogUpToDate(candidateLastIndex int, candidateLastTerm int) bool {
	lastLogIndex := len(rf.log) - 1
	lastLogTerm := rf.log[lastLogIndex].Term

	if candidateLastTerm > lastLogTerm {
		return true
	}
	if candidateLastTerm == lastLogTerm && candidateLastIndex >= lastLogIndex {
		return true
	}
	return false
}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term        int
	VoteGranted bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.state = "follower"
		rf.votesReceived = 0
	}

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	upToDate := rf.isLogUpToDate(args.LastLogIndex, args.LastLogTerm)

	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
		rf.votedFor = args.CandidateId
		reply.VoteGranted = true
		rf.lastHeartbeat = time.Now()
	}
}

// AppendEntries RPC
type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int        
	PrevLogTerm  int        
	Entries      []LogEntry 
	LeaderCommit int        
}

type AppendEntriesReply struct {
	Term    int
	Success bool
	ConflictTerm  int // term in the conflicting entry (if any)
	ConflictIndex int // first index that conflicts
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}

	rf.lastHeartbeat = time.Now()
	if args.Term > rf.currentTerm || rf.state != "follower" {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.state = "follower"
	}
	reply.Term = rf.currentTerm

	lastLogIndex := len(rf.log) - 1
	if args.PrevLogIndex > lastLogIndex {
		reply.Success = false
		reply.ConflictIndex = lastLogIndex + 1
		reply.ConflictTerm = -1
		return
	}

	if rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		reply.Success = false
		reply.ConflictTerm = rf.log[args.PrevLogIndex].Term
		// find the first index in the log with ConflictTerm
		conflictIndex := args.PrevLogIndex
		for conflictIndex > 0 && rf.log[conflictIndex-1].Term == reply.ConflictTerm {
			conflictIndex--
		}
		reply.ConflictIndex = conflictIndex
		return
	}

	// existing entry conflicts with a new one (same index but different terms),
	insertIndex := args.PrevLogIndex + 1
	for i, entry := range args.Entries {
		logIndex := insertIndex + i
		if logIndex <= lastLogIndex && rf.log[logIndex].Term != entry.Term {
			rf.log = rf.log[:logIndex]
			lastLogIndex = logIndex - 1
		}
		if logIndex > lastLogIndex {
			rf.log = append(rf.log, entry)
		}
	}

	if args.LeaderCommit > rf.commitIndex {
		newCommitIndex := args.LeaderCommit
		if newCommitIndex > len(rf.log)-1 {
			newCommitIndex = len(rf.log) - 1
		}
		rf.commitIndex = newCommitIndex
	}

	reply.Success = true
}

// example code to send a RequestVote RPC to a server.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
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
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.state != "leader" {
		return -1, -1, false
	}

	newEntry := LogEntry{Term: rf.currentTerm, Command: command}
	rf.log = append(rf.log, newEntry)

	index := len(rf.log) - 1
	term := rf.currentTerm
	isLeader := true

	go rf.leaderReplicationLoop(true)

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

func (rf *Raft) applier() {
	for rf.killed() == false {
		time.Sleep(10 * time.Millisecond)

		rf.mu.Lock()
		for rf.lastApplied < rf.commitIndex {
			rf.lastApplied++
			msg := raftapi.ApplyMsg{
				CommandValid: true,
				Command:      rf.log[rf.lastApplied].Command,
				CommandIndex: rf.lastApplied,
			}
			rf.mu.Unlock()
			rf.applyCh <- msg
			rf.mu.Lock()
		}
		rf.mu.Unlock()
	}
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

func (rf *Raft) leaderReplicationLoop(once bool) {
	sendAndHandle := func(peerId int) {
		rf.mu.Lock()
		if rf.state != "leader" {
			rf.mu.Unlock()
			return
		}

		nextIndex := rf.nextIndex[peerId]
		prevLogIndex := nextIndex - 1
		
		if prevLogIndex < 0 {
			prevLogIndex = 0 // should be safe since rf.log[0] is dummy
		}
		
		if prevLogIndex >= len(rf.log) {
			prevLogIndex = len(rf.log) - 1
			rf.nextIndex[peerId] = prevLogIndex + 1
		}
		
		prevLogTerm := rf.log[prevLogIndex].Term
		
		entries := rf.log[nextIndex:]
		
		currentTerm := rf.currentTerm
		leaderCommit := rf.commitIndex
		rf.mu.Unlock()


		args := AppendEntriesArgs{
			Term:         currentTerm,
			LeaderId:     rf.me,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  prevLogTerm,
			Entries:      entries,
			LeaderCommit: leaderCommit,
		}
		reply := AppendEntriesReply{}

		ok := rf.sendAppendEntries(peerId, &args, &reply)

		if ok {
			rf.mu.Lock()
			defer rf.mu.Unlock()

			if rf.state != "leader" || args.Term != rf.currentTerm {
				return
			}

			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.state = "follower"
				rf.votedFor = -1
				return
			}

			if reply.Success {
				newMatchIndex := args.PrevLogIndex + len(args.Entries)
				if newMatchIndex > rf.matchIndex[peerId] {
					rf.matchIndex[peerId] = newMatchIndex
					rf.nextIndex[peerId] = newMatchIndex + 1
				}

				N := len(rf.log) - 1
				for N > rf.commitIndex {
					if rf.log[N].Term != rf.currentTerm {
						break
					}
					
					replicatedCount := 1 
					for i := range rf.peers {
						if i != rf.me && rf.matchIndex[i] >= N {
							replicatedCount++
						}
					}

					if replicatedCount > len(rf.peers)/2 {
						rf.commitIndex = N
						break
					}
					N--
				}
			} else {
				if reply.ConflictTerm != -1 {
					lastIndexOfConflictTerm := -1
					for i := len(rf.log) - 1; i >= 1; i-- {
						if rf.log[i].Term == reply.ConflictTerm {
							lastIndexOfConflictTerm = i
							break
						}
					}

					if lastIndexOfConflictTerm > 0 {
						rf.nextIndex[peerId] = lastIndexOfConflictTerm + 1
					} else {
						rf.nextIndex[peerId] = reply.ConflictIndex
					}
				} else if reply.ConflictIndex != 0 {
					rf.nextIndex[peerId] = reply.ConflictIndex
				} else {
					rf.nextIndex[peerId] = nextIndex - 1
				}
				
				if rf.nextIndex[peerId] < 1 {
					rf.nextIndex[peerId] = 1
				}
			}
		}
	}

	for peerId := range rf.peers {
		if peerId == rf.me {
			continue
		}
		go sendAndHandle(peerId)
	}

	if once {
		return
	}

	for rf.killed() == false {
		rf.mu.Lock()
		if rf.state != "leader" {
			rf.mu.Unlock()
			return
		}
		rf.mu.Unlock()

		for peerId := range rf.peers {
			if peerId == rf.me {
				continue
			}
			go sendAndHandle(peerId)
		}

		time.Sleep(120 * time.Millisecond)
	}
}

func (rf *Raft) holdElection() {
	rf.mu.Lock()
	if rf.state == "leader" {
		rf.mu.Unlock()
		return
	}

	rf.state = "candidate"
	rf.currentTerm += 1
	term := rf.currentTerm
	rf.votedFor = rf.me
	rf.votesReceived = 1 // voted for self
	rf.lastHeartbeat = time.Now()

	lastLogIndex := len(rf.log) - 1
	lastLogTerm := rf.log[lastLogIndex].Term
	rf.mu.Unlock()

	for peerId := range rf.peers {
		if peerId == rf.me {
			continue
		}

		args := RequestVoteArgs{
			Term:         term,
			CandidateId:  rf.me,
			LastLogIndex: lastLogIndex,
			LastLogTerm:  lastLogTerm,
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

	if reply.Term < rf.currentTerm {
		return
	}

	if reply.Term > rf.currentTerm {
		rf.currentTerm = reply.Term
		rf.state = "follower"
		rf.votedFor = -1
		return
	}

	if rf.state != "candidate" {
		return
	}

	if reply.VoteGranted {
		rf.votesReceived++
		if rf.votesReceived > len(rf.peers)/2 && rf.state == "candidate" {
			rf.state = "leader"
			rf.votedFor = -1

			lastLogIndex := len(rf.log) - 1
			for i := range rf.peers {
				rf.nextIndex[i] = lastLogIndex + 1
				rf.matchIndex[i] = 0
			}

			go rf.leaderReplicationLoop(false)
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
	rf.applyCh = applyCh

	// Your initialization code here (3A, 3B, 3C).

	rf.state = "follower"

	rf.currentTerm = 0
	rf.votedFor = -1
	rf.votesReceived = 0
	rf.log = []LogEntry{{Term: 0, Command: nil}}

	rf.commitIndex = 0
	rf.lastApplied = 0

	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))
	for i := range rf.peers {
		rf.nextIndex[i] = len(rf.log)
		rf.matchIndex[i] = 0
	}
	rf.lastHeartbeat = time.Now()

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()
	go rf.applier()

	return rf
}
