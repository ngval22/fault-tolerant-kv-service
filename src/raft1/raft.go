package raft

// The file raftapi/raft.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// Make() creates a new raft peer that implements the raft interface.

import (
	"bytes" // needed for serialization
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"6.5840/labgob" // needed for serialization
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

	// persistent state includes: currentTerm, votedFor, and log[]
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	// encode the persistent fields
	if e.Encode(rf.currentTerm) != nil ||
		e.Encode(rf.votedFor) != nil ||
		e.Encode(rf.log) != nil {
		// handle error if necessary, though typical usage assumes success
	}

	raftstate := w.Bytes()
	// save the encoded state, nil for the snapshot since 3D is not implemented yet
	rf.persister.Save(raftstate, nil)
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
	
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)

	var currentTerm int
	var votedFor int
	var log []LogEntry

	// decode the persistent fields
	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&log) != nil {
		// if there's an error during decode, we'll just ignore the corrupted state
		// for lab purposes. In a real system, you might log the error and crash.
		return
	} else {
		rf.currentTerm = currentTerm
		rf.votedFor = votedFor
		rf.log = log
	}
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

	// if candidate's term is greater, convert to follower and update term
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.state = "follower"
		rf.votesReceived = 0
		rf.persist() // persistent state change
	}

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	upToDate := rf.isLogUpToDate(args.LastLogIndex, args.LastLogTerm)

	// vote if votedFor is null or candidateId, and candidate's log is up-to-date
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
		rf.votedFor = args.CandidateId
		reply.VoteGranted = true
		rf.lastHeartbeat = time.Now()
		rf.persist() // persistent state change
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

	// 1. Reply false if term < currentTerm
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}

	// Reset heartbeat timer - we've heard from a valid leader
	rf.lastHeartbeat = time.Now()

	// 2. If RPC request contains a newer term:
	// update currentTerm, reset votedFor, convert to follower.
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.state = "follower"
		rf.persist() // State changed, persist immediately
	} else if rf.state != "follower" {
		// 3. If RPC request is for the current term but we are a Candidate or Leader:
		// recognize the valid leader and step down, but DO NOT reset votedFor.
		rf.state = "follower"
		// No persist() needed - 'state' is not persisted
	}

	reply.Term = rf.currentTerm

	// 4. Check log consistency (PrevLogIndex/PrevLogTerm)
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
		
		// Optimization: find the first index of the conflicting term
		conflictIndex := args.PrevLogIndex
		for conflictIndex > 0 && rf.log[conflictIndex-1].Term == reply.ConflictTerm {
			conflictIndex--
		}
		reply.ConflictIndex = conflictIndex
		return
	}

	// 5. Log Reconciliation (Truncate and Append)
	insertIndex := args.PrevLogIndex + 1
	logModified := false

	for i, entry := range args.Entries {
		logIndex := insertIndex + i
		if logIndex < len(rf.log) {
			// Entry exists at this index
			if rf.log[logIndex].Term != entry.Term {
				// Conflict: truncate from this point and append new entry
				rf.log = rf.log[:logIndex]
				rf.log = append(rf.log, entry)
				logModified = true
			}
			// If terms match, skip (idempotency)
		} else {
			// Beyond current log, append new entry
			rf.log = append(rf.log, entry)
			logModified = true
		}
	}
	
	if logModified {
		rf.persist()
	}

	// 6. Update Commit Index
	if args.LeaderCommit > rf.commitIndex {
		lastMatchIndex := args.PrevLogIndex + len(args.Entries)

		if args.LeaderCommit < lastMatchIndex {
			rf.commitIndex = args.LeaderCommit
		} else {
			rf.commitIndex = lastMatchIndex
		}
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
	rf.persist() // persistent state change: log was modified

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
		var msgsToApply []raftapi.ApplyMsg
		for rf.lastApplied < rf.commitIndex {
			rf.lastApplied++
			msgsToApply = append(msgsToApply, raftapi.ApplyMsg{
				CommandValid: true,
				Command:      rf.log[rf.lastApplied].Command,
				CommandIndex: rf.lastApplied,
			})
		}
		
		rf.mu.Unlock()

		for _, msg := range msgsToApply {
			rf.applyCh <- msg
		}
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

		electionTimeout := 400 + (rand.Int63() % 150)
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
		
		rawEntries := rf.log[nextIndex:]
        entries := make([]LogEntry, len(rawEntries))
        copy(entries, rawEntries)
		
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
				rf.persist() // persistent state change
				return
			}

			if reply.Success {
				newMatchIndex := args.PrevLogIndex + len(args.Entries)
				if newMatchIndex > rf.matchIndex[peerId] {
					rf.matchIndex[peerId] = newMatchIndex
					rf.nextIndex[peerId] = newMatchIndex + 1
				}

				// rule 5.3: If there exists an N > commitIndex such that N is replicated on a majority
				// of servers, and log[N].term == currentTerm: set commitIndex = N.
				// Search backward for the largest N
				N := len(rf.log) - 1
				for N > rf.commitIndex {
					if rf.log[N].Term != rf.currentTerm {
						break // only commit entries from current term
					}
					
					replicatedCount := 1 // including leader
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
				// Optimization: faster log backtracking
				// Case 3: follower's log is too short (ConflictTerm == -1 and ConflictIndex is lastLogIndex + 1 in AppendEntries)
				if reply.ConflictTerm == -1 {
					rf.nextIndex[peerId] = reply.ConflictIndex
				} else {
					// Follower has a conflict. Check if leader has ConflictTerm.
					lastIndexOfConflictTerm := -1
					for i := len(rf.log) - 1; i >= 1; i-- {
						if rf.log[i].Term == reply.ConflictTerm {
							lastIndexOfConflictTerm = i
							break
						}
					}

					if lastIndexOfConflictTerm > 0 {
						// Case 2: leader has XTerm, set nextIndex to the index after leader's last entry for XTerm
						rf.nextIndex[peerId] = lastIndexOfConflictTerm + 1
					} else {
						// Case 1: leader doesn't have XTerm, set nextIndex = XIndex
						rf.nextIndex[peerId] = reply.ConflictIndex
					}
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

	// increment currentTerm and change state to candidate
	rf.state = "candidate"
	rf.currentTerm += 1
	term := rf.currentTerm
	rf.votedFor = rf.me
	rf.votesReceived = 1 // voted for self
	rf.lastHeartbeat = time.Now()
	rf.persist() // persistent state change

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
		rf.persist() // persistent state change
		return
	}

	if rf.state != "candidate" {
		return
	}

	if reply.VoteGranted {
		rf.votesReceived++
		if rf.votesReceived > len(rf.peers)/2 && rf.state == "candidate" {
			rf.state = "leader"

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
	rf.log = []LogEntry{{Term: 0, Command: nil}} // always start with a dummy entry at index 0

	rf.commitIndex = 0
	rf.lastApplied = 0

	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))
	// note: nextIndex and matchIndex are volatile state and will be initialized below or upon becoming leader

	rf.lastHeartbeat = time.Now()

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// after reading persistent state, volatile state must be initialized
	// nextIndex and matchIndex depend on the log length, which is now restored
	lastLogIndex := len(rf.log)
	for i := range rf.peers {
		// for a new peer, or a restarted one, nextIndex is log length + 1
		rf.nextIndex[i] = lastLogIndex
		rf.matchIndex[i] = 0
	}

	// start ticker goroutine to start elections
	go rf.ticker()
	go rf.applier()

	return rf
}
