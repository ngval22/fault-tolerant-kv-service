package raft

import (
	"bytes"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	"6.5840/tester1"
)

type LogEntry struct {
	Term    int
	Command interface{}
}

type Raft struct {
	mu        sync.Mutex
	peers     []*labrpc.ClientEnd
	persister *tester.Persister
	me        int
	dead      int32

	state         string
	lastHeartbeat time.Time
	votesReceived int
	applyCh       chan raftapi.ApplyMsg

	currentTerm int
	votedFor    int
	log         []LogEntry

	commitIndex int
	lastApplied int

	nextIndex  []int
	matchIndex []int
}

func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == "leader"
}

func (rf *Raft) persist() {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	raftstate := w.Bytes()
	rf.persister.Save(raftstate, nil)
}

func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 {
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var currentTerm int
	var votedFor int
	var log []LogEntry
	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&log) != nil {
		return
	}
	rf.currentTerm = currentTerm
	rf.votedFor = votedFor
	rf.log = log
}

func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}

func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).
}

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

type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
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
		rf.persist()
	}

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	upToDate := rf.isLogUpToDate(args.LastLogIndex, args.LastLogTerm)

	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
		rf.votedFor = args.CandidateId
		reply.VoteGranted = true
		rf.lastHeartbeat = time.Now()
		rf.persist()
	}
}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictTerm  int
	ConflictIndex int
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

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.state = "follower"
		rf.persist()
	} else if rf.state != "follower" {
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
		conflictIndex := args.PrevLogIndex
		for conflictIndex > 0 && rf.log[conflictIndex-1].Term == reply.ConflictTerm {
			conflictIndex--
		}
		reply.ConflictIndex = conflictIndex
		return
	}

	insertIndex := args.PrevLogIndex + 1
	logModified := false

	for i := 0; i < len(args.Entries); i++ {
		logIndex := insertIndex + i
		if logIndex < len(rf.log) {
			if rf.log[logIndex].Term != args.Entries[i].Term {
				rf.log = rf.log[:logIndex]
				rf.log = append(rf.log, args.Entries[i:]...)
				logModified = true
				break
			}
		} else {
			rf.log = append(rf.log, args.Entries[i:]...)
			logModified = true
			break
		}
	}

	if logModified {
		rf.persist()
	}

	if args.LeaderCommit > rf.commitIndex {
		lastNewEntryIndex := args.PrevLogIndex + len(args.Entries)
		if args.LeaderCommit < lastNewEntryIndex {
			rf.commitIndex = args.LeaderCommit
		} else {
			rf.commitIndex = lastNewEntryIndex
		}
	}

	reply.Success = true
}

func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.state != "leader" {
		return -1, -1, false
	}

	newEntry := LogEntry{Term: rf.currentTerm, Command: command}
	rf.log = append(rf.log, newEntry)
	rf.persist()

	index := len(rf.log) - 1
	term := rf.currentTerm
	isLeader := true

	return index, term, isLeader
}

func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

func (rf *Raft) applier() {
	for rf.killed() == false {
		rf.mu.Lock()
		var msgsToApply []raftapi.ApplyMsg
		
		if rf.commitIndex > rf.lastApplied {
			for i := rf.lastApplied + 1; i <= rf.commitIndex; i++ {
				msgsToApply = append(msgsToApply, raftapi.ApplyMsg{
					CommandValid: true,
					Command:      rf.log[i].Command,
					CommandIndex: i,
				})
			}
			rf.lastApplied = rf.commitIndex
		}
		rf.mu.Unlock()

		for _, msg := range msgsToApply {
			rf.applyCh <- msg
		}
		
		time.Sleep(10 * time.Millisecond)
	}
}

func (rf *Raft) ticker() {
	for rf.killed() == false {
		rf.mu.Lock()
		state := rf.state
		lastHeartbeat := rf.lastHeartbeat
		rf.mu.Unlock()

		electionTimeout := 400 + (rand.Int63() % 150)
		timePassed := time.Since(lastHeartbeat)
		
		if state != "leader" && timePassed > time.Duration(electionTimeout)*time.Millisecond {
			go rf.holdElection()
		}

		ms := 50 + (rand.Int63() % 300)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

func (rf *Raft) leaderReplicationLoop() {
	sendAndHandle := func(peerId int) {
		rf.mu.Lock()
		if rf.state != "leader" {
			rf.mu.Unlock()
			return
		}

		nextIndex := rf.nextIndex[peerId]
		prevLogIndex := nextIndex - 1
		
		if prevLogIndex < 0 {
			prevLogIndex = 0 
		}
		
		if prevLogIndex >= len(rf.log) {
			prevLogIndex = len(rf.log) - 1
		}
		
		prevLogTerm := rf.log[prevLogIndex].Term
		
		rawEntries := rf.log[nextIndex:]
		entries := make([]LogEntry, len(rawEntries))
		copy(entries, rawEntries)
		
		currentTerm := rf.currentTerm
		leaderCommit := rf.commitIndex
		leaderId := rf.me
		rf.mu.Unlock()

		args := AppendEntriesArgs{
			Term:         currentTerm,
			LeaderId:     leaderId,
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
				rf.persist()
				return
			}

			if reply.Success {
				newMatchIndex := args.PrevLogIndex + len(args.Entries)
				if newMatchIndex > rf.matchIndex[peerId] {
					rf.matchIndex[peerId] = newMatchIndex
					rf.nextIndex[peerId] = newMatchIndex + 1
				}

				for N := len(rf.log) - 1; N > rf.commitIndex; N-- {
					if rf.log[N].Term == rf.currentTerm {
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
					}
				}
			} else {
				if reply.ConflictTerm == -1 {
					rf.nextIndex[peerId] = reply.ConflictIndex
				} else {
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
				}
				if rf.nextIndex[peerId] < 1 {
					rf.nextIndex[peerId] = 1
				}
			}
		}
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
			go func(p int) {
				sendAndHandle(p)
			}(peerId)
		}

		time.Sleep(100 * time.Millisecond)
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
	rf.votedFor = rf.me
	rf.votesReceived = 1
	rf.lastHeartbeat = time.Now()
	rf.persist()

	term := rf.currentTerm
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
		
		go func(p int) {
			var reply RequestVoteReply
			ok := rf.peers[p].Call("Raft.RequestVote", &args, &reply)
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
		rf.persist()
		return
	}

	if rf.state != "candidate" {
		return
	}

	if reply.VoteGranted {
		rf.votesReceived++
		if rf.votesReceived > len(rf.peers)/2 {
			rf.state = "leader"
			
			lastLogIndex := len(rf.log) - 1
			for i := range rf.peers {
				rf.nextIndex[i] = lastLogIndex + 1
				rf.matchIndex[i] = 0
			}

			go rf.leaderReplicationLoop()
		}
	}
}

func Make(peers []*labrpc.ClientEnd, me int,
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me
	rf.applyCh = applyCh

	rf.state = "follower"
	rf.currentTerm = 0
	rf.votedFor = -1
	rf.log = []LogEntry{{Term: 0, Command: nil}} 

	rf.commitIndex = 0
	rf.lastApplied = 0

	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))

	rf.lastHeartbeat = time.Now()

	rf.readPersist(persister.ReadRaftState())
	
	rand.Seed(time.Now().UnixNano() + int64(me))

	go rf.ticker()
	go rf.applier()

	return rf
}
