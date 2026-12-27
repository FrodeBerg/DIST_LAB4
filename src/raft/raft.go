package raft

//
// this is an outline of the API that raft must expose to
// the service (or tester). see comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester)
//   in the same server.
//

import (
	//	"bytes"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	//	"6.5840/labgob"
	"6.5840/labrpc"
)

// as each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
//
// in part 2D you'll want to send other kinds of messages (e.g.,
// snapshots) on the applyCh, but set CommandValid to false for these
// other uses.
const debugA = false
const debugB = false

type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int

	// For 2D:
	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

type LogEntry struct {
	Command interface{} // Kanske behöver ändras senare
	Term    int
}

type RaftState int

const (
	Follower RaftState = iota
	Candidate
	Leader
)

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *Persister          // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	dead      int32               // set by Kill()

	// Your data here (2A, 2B, 2C).

	// Persistent state on all servers
	votedFor    int
	currentTerm int
	logs        []LogEntry
	state       RaftState
	// volatile state on all servers
	commitIndex             int
	lastApplied             int
	lastLeaderCommunication time.Time
	electionTimeOut         int

	// Volatile state on leaders
	nextIndex  []int
	matchIndex []int
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.

	applyChannel chan ApplyMsg
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == Leader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (2C).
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
	// Your code here (2C).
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

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (2D).

}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (2A, 2B).
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (2A).
	Term        int
	VoteGranted bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (2A, 2B).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if debugA {
		fmt.Printf("RequestVote || Raft ID: %v, Candidate ID: %v \n", rf.me, args.CandidateId)
	}
	// Fortsätt endast om term är samma
	if args.Term < rf.currentTerm {
		reply.VoteGranted = false
		reply.Term = rf.currentTerm
		return
	}
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.state = Follower
	}

	lastLogIndex := len(rf.logs)
	lastLogTerm := 0
	if lastLogIndex > 0 {
		lastLogTerm = rf.logs[lastLogIndex-1].Term
	}

	candidateLogIsUpToDate :=
		args.LastLogTerm > lastLogTerm ||
			(args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex)

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	// -1 istället för nil
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && candidateLogIsUpToDate {
		rf.lastLeaderCommunication = time.Now()
		rf.votedFor = args.CandidateId
		rf.resetTimeout()
		reply.VoteGranted = true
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
	Term    int
	Success bool
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if debugA {
		fmt.Printf("AppendEntries || Raft ID: %v, Leader ID: %v \n", rf.me, args.LeaderId)
	}
	reply.Term = rf.currentTerm
	reply.Success = false
	if args.Term < rf.currentTerm {
		// §5.1
		return
	}
	// kanske inte behövs
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
	}
	reply.Term = rf.currentTerm
	rf.state = Follower
	rf.resetTimeout()

	// §5.3
	if args.PrevLogIndex > len(rf.logs) {
		return
	}
	// §5.3
	if args.PrevLogIndex > 0 && args.PrevLogTerm != rf.logs[args.PrevLogIndex-1].Term {
		return
	}
	// 3. och 4.
	for i, entry := range args.Entries {
		logIndex := args.PrevLogIndex + i
		if logIndex < len(rf.logs) {
			if rf.logs[logIndex].Term != entry.Term {
				rf.logs = append(rf.logs[:logIndex], args.Entries[i:]...)
				break
			}
		} else {
			rf.logs = append(rf.logs, args.Entries[i:]...)
			break
		}
	}

	// 5.
	if args.LeaderCommit > rf.commitIndex {
		lastNewEntryIndex := args.PrevLogIndex + len(args.Entries)
		newCommitIndex := args.LeaderCommit
		if lastNewEntryIndex < newCommitIndex {
			newCommitIndex = lastNewEntryIndex
		}
		if newCommitIndex > rf.commitIndex {
			rf.commitIndex = newCommitIndex
		}
	}

	reply.Success = true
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

	// Your code here (2B).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	index := rf.commitIndex
	term := rf.currentTerm
	isLeader := rf.state == Leader

	if !isLeader {
		return index, term, isLeader
	}
	rf.logs = append(rf.logs, LogEntry{command, term})
	return len(rf.logs), term, isLeader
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

func (rf *Raft) resetTimeout() {
	rf.lastLeaderCommunication = time.Now()
	ms := 250 + (rand.Int() % 100) // måste vara mer än ticker timeout
	rf.electionTimeOut = ms
}

// Leader skickar append entries
func (rf *Raft) leaderHeartbeat() {
	rf.mu.Lock()
	if rf.state != Leader {
		rf.mu.Unlock()
		return
	}
	me := rf.me
	currentTerm := rf.currentTerm
	lastLogIndex := len(rf.logs)
	lastLogTerm := 0
	if lastLogIndex > 0 {
		lastLogTerm = rf.logs[lastLogIndex-1].Term
	}
	leaderCommit := rf.commitIndex
	rf.mu.Unlock()

	args := AppendEntriesArgs{
		Term:         currentTerm,
		LeaderId:     me,
		PrevLogIndex: lastLogIndex,
		PrevLogTerm:  lastLogTerm,
		LeaderCommit: leaderCommit,
	}
	for i := 0; i < len(rf.peers); i++ {
		if i == me {
			continue
		}
		go func(server int) {
			reply := AppendEntriesReply{}
			if !rf.sendAppendEntries(server, &args, &reply) {
				return
			}

			rf.mu.Lock()
			// Om någon skulle vara före i terms (exempelvis vi dissconnectar) blir vi follower igen
			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.votedFor = -1
				rf.state = Follower
			}
			rf.mu.Unlock()
		}(i)
	}
}

func (rf *Raft) checkElection() {
	rf.mu.Lock()
	// Ingen idee att påbörja election om vi redan är leaders
	if rf.state == Leader {
		rf.mu.Unlock()
		return
	}
	if time.Since(rf.lastLeaderCommunication) >= time.Duration(rf.electionTimeOut)*time.Millisecond {
		// Data för locks
		rf.state = Candidate
		rf.resetTimeout()
		rf.currentTerm += 1
		rf.votedFor = rf.me
		lastLogIndex := len(rf.logs)
		lastLogTerm := 0
		if debugA {
			fmt.Printf("Election started by Raft ID: %v \n", rf.me)
		}
		if lastLogIndex > 0 {
			lastLogTerm = rf.logs[lastLogIndex-1].Term
		}
		me := rf.me
		currentTerm := rf.currentTerm
		rf.mu.Unlock()

		args := RequestVoteArgs{currentTerm, me, lastLogIndex, lastLogTerm}
		type voteResult struct {
			ok          bool
			term        int
			voteGranted bool
		}
		voteResults := make(chan voteResult, len(rf.peers)-1)
		for i := 0; i < len(rf.peers); i++ {
			if i == me {
				continue
			}
			go func(server int) {
				reply := RequestVoteReply{}
				ok := rf.sendRequestVote(server, &args, &reply)

				rf.mu.Lock()
				// Samma som i append entries
				if ok && reply.Term > rf.currentTerm {
					rf.currentTerm = reply.Term
					rf.votedFor = -1
					rf.state = Follower
				}
				rf.mu.Unlock()

				voteResults <- voteResult{
					ok:          ok,
					term:        reply.Term,
					voteGranted: reply.VoteGranted,
				}
			}(i)
		}

		voteCounts := 1
		remaining := len(rf.peers) - 1
		for remaining > 0 && voteCounts <= len(rf.peers)/2 {
			result := <-voteResults
			remaining--
			rf.mu.Lock()

			if result.ok && rf.currentTerm == currentTerm &&
				rf.state == Candidate && result.term == currentTerm &&
				result.voteGranted {
				voteCounts += 1
			}
			stillCandidate := rf.currentTerm == currentTerm && rf.state == Candidate
			rf.mu.Unlock()
			if !stillCandidate {
				break
			}
		}
		// vi blir leader om vi har majoritet
		if voteCounts > len(rf.peers)/2 {
			rf.mu.Lock()
			if rf.currentTerm == currentTerm && rf.state == Candidate {
				rf.state = Leader
				if debugA {
					fmt.Printf("New leader ID: %v \n", rf.me)
				}
				rf.nextIndex = make([]int, len(rf.peers)) // osäker på dessa
				rf.matchIndex = make([]int, len(rf.peers))
				for i := range rf.nextIndex {
					rf.nextIndex[i] = len(rf.logs) + 1
				}
			}
			rf.mu.Unlock()
		}
	} else {
		rf.mu.Unlock()
	}

}

func (rf *Raft) ticker() {
	for rf.killed() == false {
		// Your code here (2A)
		// Check if a leader election should be started.
		rf.checkElection()

		rf.leaderHeartbeat()
		// pause for a random amount of time between 100 and 250
		// milliseconds.
		ms := 100 + (rand.Int63() % 150)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

func (rf *Raft) applyMsg() {
	for !rf.killed() {
		rf.mu.Lock()
		if rf.lastApplied < rf.commitIndex {
			index := rf.lastApplied + 1
			entry := rf.logs[index-1]
			msg := ApplyMsg{
				CommandValid: true,
				Command:      entry.Command,
				CommandIndex: index,
			}
			rf.mu.Unlock()

			rf.applyChannel <- msg

			rf.mu.Lock()
			rf.lastApplied = index
			rf.mu.Unlock()
			continue
		}
		rf.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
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
	persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	// Your initialization code here (2A, 2B, 2C).
	rf.votedFor = -1
	rf.resetTimeout()
	rf.state = Follower
	rf.applyChannel = applyCh
	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()
	go rf.applyMsg()

	return rf
}
