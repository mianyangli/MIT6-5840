package raft

// The file raftapi/raft.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// Make() creates a new raft peer that implements the raft interface.

import (
	//	"bytes"

	"bytes"
	"math/rand"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	//	"6.5840/labgob"

	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

type RaftState int

const (
	Follower RaftState = iota
	Candidate
	Leader
)

type LogEntry struct {
	Term    int
	Command interface{}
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
	State           RaftState
	LastHeard       time.Time
	ElectionTimeout time.Duration

	CurrentTerm       int        // latest term server has seen
	VoteFor           int64      // candidateID that received vote in current term
	Logs              []LogEntry // all entries contains command state in the machine
	LastIncludedIndex int
	LastIncludedTerm  int

	commitIndex int                   // index of highest entry committed
	lastApplied int                   //
	applyCh     chan raftapi.ApplyMsg // apply To State machine

	nextIndex  []int // for each server， index of entry should be send
	matchIndex []int // for each server,  highest index known by leader
}

type AppendEntryArgs struct {
	Term     int
	LeaderID int

	Entries []LogEntry // 日志条目， 如果为空， 那么就是心跳包

	PrevLogIndex int // 告知对方应该匹配到了哪里
	PrevLogTerm  int // 告知对方匹配到的位置的任期应该是多少

	LastCommitedIndex int
}

type AppendEntryReply struct {
	Term    int
	Success bool

	ConflictIndex int
	ConflictTerm  int
}

type InstallSnapshotReply struct {
	Term    int
	Success bool
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderID          int
	LastIncludedIndex int // 快照截断位置
	LastIncludedTerm  int // 快照截断位置的任期
	Snapshot          []byte
}

type AppendPlan struct {
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
}

// return logical firstIndex
func (rf *Raft) firstIndex() int {
	return rf.LastIncludedIndex
}

// return logical lastIndex
func (rf *Raft) lastIndex() int {
	return rf.LastIncludedIndex + len(rf.Logs) - 1
}

// return physical index
func (rf *Raft) toSliceIndex(logicIndex int) int {
	return logicIndex - rf.LastIncludedIndex
}

// return physical term of the index
func (rf *Raft) logTerm(logicIndex int) int {
	return rf.Logs[rf.toSliceIndex(logicIndex)].Term
}

// return physical logEntry of the index
func (rf *Raft) logEntry(logicIndex int) LogEntry {
	return rf.Logs[rf.toSliceIndex(logicIndex)]
}

func (rf *Raft) RefreshElectionTimeOut() {
	rf.LastHeard = time.Now()
	rf.ElectionTimeout =
		time.Duration(300+rand.Intn(300)) * time.Millisecond
}

// func sameRSMOp(a, b rsm.Op) bool {
// 	if a.Me != b.Me || a.Id != b.Id {
// 		return false
// 	}
// 	return reflect.DeepEqual(a.Req, b.Req)
// }

// func sameCommand(a, b any) bool {
// 	switch x := a.(type) {
// 	case rsm.Op:
// 		y, ok := b.(rsm.Op)
// 		if !ok {
// 			return false
// 		}
// 		return sameRSMOp(x, y)
// 	default:
// 		return reflect.DeepEqual(a, b)
// 	}
// }

// func sameLogEntry(a, b LogEntry) bool {
// 	if a.Term != b.Term {
// 		return false
// 	}

// 	return sameCommand(a.Command, b.Command)
// }

// send AppendEntries RPCs.
func (rf *Raft) AppendEntry(args *AppendEntryArgs, reply *AppendEntryReply) {
	// whether this is a heartbeat or log replication, the first step is to
	// check whether the term in the arguments is consistent with the receiver`s
	// current term
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Success = false
	reply.Term = rf.CurrentTerm
	reply.ConflictTerm = -1
	reply.ConflictIndex = 0

	// 压回
	if args.Term < rf.CurrentTerm {
		return
	}

	//变成Fllower， 并且， 跟随Term， 变化VoteFor
	if args.Term > rf.CurrentTerm {
		rf.CurrentTerm = args.Term
		rf.VoteFor = -1
		rf.persist()

	}

	// 此时， 相应成功， 将自己变成Fllower。 接下来都是处理日志复制和快照
	rf.State = Follower
	rf.RefreshElectionTimeOut()
	reply.Term = rf.CurrentTerm

	// 处理日志复制和响应快照
	// 如果当前端点的以确定日志，小于对面的认为应该确定的索引
	if rf.toSliceIndex(args.PrevLogIndex) >= len(rf.Logs) {
		reply.ConflictIndex = rf.lastIndex() + 1
		reply.ConflictTerm = -1
		return
	}

	// leader节点的日志更短？并且小于了快照
	if args.PrevLogIndex < rf.firstIndex() {
		reply.ConflictIndex = rf.firstIndex()
		reply.ConflictTerm = -1
		return
	}

	if rf.logTerm(args.PrevLogIndex) != args.PrevLogTerm {
		reply.ConflictTerm = rf.logTerm(args.PrevLogIndex)
		confilctIndex := args.PrevLogIndex
		for confilctIndex > rf.firstIndex() && rf.logTerm(confilctIndex-1) == reply.ConflictTerm {
			confilctIndex--
		}
		reply.ConflictIndex = confilctIndex
		return
	}

	// 接下来就是leader可以开始同步的阶段
	reply.Success = true
	if len(args.Entries) == 0 {
		if args.LastCommitedIndex > rf.commitIndex {
			rf.commitIndex = min(args.LastCommitedIndex, rf.lastIndex())
		}
		return
	}

	// 截断
	begin := rf.toSliceIndex(args.PrevLogIndex) + 1
	for i := 0; i < len(args.Entries); i++ {
		if begin+i >= len(rf.Logs) {
			args.Entries = args.Entries[i:]
			rf.Logs = append(rf.Logs, args.Entries...)
			rf.persist()

			i = len(args.Entries)
			break
		}
		if !reflect.DeepEqual(rf.Logs[begin+i], args.Entries[i]) {
			rf.Logs = rf.Logs[:begin+i]
			rf.Logs = append(rf.Logs, args.Entries[i:]...)
			rf.persist()

			break
		}
	}
	// fmt.Printf("AppendEntry %d is curpeer:", rf.me)
	// for i := range rf.Logs {
	// 	fmt.Printf(" %v", rf.Logs[i])
	// }
	// fmt.Println()
	// rf.Logs = rf.Logs[:args.PrevLogIndex+1]
	// rf.Logs = append(rf.Logs, args.Entries...)
	if args.LastCommitedIndex > rf.commitIndex {
		rf.commitIndex = min(args.LastCommitedIndex, rf.lastIndex())
	}

}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	// 如果对方太旧
	if args.Term < rf.CurrentTerm {
		reply.Success = false
		reply.Term = rf.CurrentTerm
		rf.mu.Unlock()
		return
	}

	// 如果对方太新
	if args.Term > rf.CurrentTerm {
		rf.CurrentTerm = args.Term
		rf.VoteFor = -1
	}

	// 接受到对方的心跳，并且刷新超时时间
	reply.Success = true
	reply.Term = rf.CurrentTerm
	rf.State = Follower
	rf.RefreshElectionTimeOut()

	// 快照太旧了， 不需要生成新快照
	if args.LastIncludedIndex <= rf.LastIncludedIndex {
		rf.persist()
		rf.mu.Unlock()
		return
	}

	// 快照不旧, 就更新快照。 更新快照之前先判断是否保留日志
	if args.LastIncludedIndex >= rf.firstIndex() &&
		args.LastIncludedIndex < rf.lastIndex() &&
		rf.logTerm(args.LastIncludedIndex) == args.LastIncludedTerm {
		tail := rf.Logs[rf.toSliceIndex(args.LastIncludedIndex)+1:]
		rf.Logs = append([]LogEntry{{Term: args.LastIncludedTerm, Command: nil}}, tail...)
	} else {
		rf.Logs = []LogEntry{{Term: args.LastIncludedTerm, Command: nil}}
	}

	// 更新快照截断位置
	rf.LastIncludedIndex = args.LastIncludedIndex
	rf.LastIncludedTerm = args.LastIncludedTerm

	// 更新commit
	rf.commitIndex = max(rf.commitIndex, args.LastIncludedIndex)
	rf.lastApplied = max(rf.lastApplied, args.LastIncludedIndex)

	//
	rf.persister.Save(rf.Getraftstate(), args.Snapshot)
	msg := raftapi.ApplyMsg{
		SnapshotValid: true,
		Snapshot:      args.Snapshot,
		SnapshotTerm:  args.LastIncludedTerm,
		SnapshotIndex: args.LastIncludedIndex,
	}
	rf.mu.Unlock()
	rf.applyCh <- msg
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	var term int
	var isleader bool
	// Your code here (3A).
	term = rf.CurrentTerm
	isleader = rf.State == Leader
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
	raftstate := rf.Getraftstate()
	rf.persister.Save(raftstate, rf.persister.ReadSnapshot())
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
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var currenTerm int
	var voteFor int64
	var logs []LogEntry
	var lastIncludeIndex int
	var lastIncludeTerm int
	if d.Decode(&currenTerm) != nil ||
		d.Decode(&voteFor) != nil ||
		d.Decode(&logs) != nil ||
		d.Decode(&lastIncludeIndex) != nil ||
		d.Decode(&lastIncludeTerm) != nil {
		// decode error
	} else {
		rf.CurrentTerm = currenTerm
		rf.VoteFor = voteFor
		rf.Logs = logs
		rf.LastIncludedIndex = lastIncludeIndex
		rf.LastIncludedTerm = lastIncludeTerm
	}
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}

func (rf *Raft) Getraftstate() []byte {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(rf.CurrentTerm)
	e.Encode(rf.VoteFor)
	e.Encode(rf.Logs)
	e.Encode(rf.LastIncludedIndex)
	e.Encode(rf.LastIncludedTerm)
	raftstate := w.Bytes()

	return raftstate
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if index > rf.LastIncludedIndex && index <= rf.lastApplied {
		term := rf.logTerm(index)
		pyIdx := rf.toSliceIndex(index)

		//裁剪
		tail := rf.Logs[pyIdx+1:]
		rf.Logs = append([]LogEntry{{Term: term, Command: nil}}, tail...)
		rf.LastIncludedIndex = index
		rf.LastIncludedTerm = term

		raftstate := rf.Getraftstate()
		rf.persister.Save(raftstate, snapshot)
	}
}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term         int
	PeerID       int
	LastLogIndex int
	LastLogTerm  int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term        int
	VoteSuccess bool
}

func (rf *Raft) IsOlder(args *RequestVoteArgs) bool {
	myLastIndex := rf.lastIndex()
	myLastTerm := rf.logTerm(myLastIndex)
	if myLastTerm > args.LastLogTerm {
		return true
	}
	if myLastTerm == args.LastLogTerm &&
		myLastIndex > args.LastLogIndex {
		return true
	}
	return false
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	// Your code here (3A, 3B).
	if rf.CurrentTerm > args.Term {
		reply.VoteSuccess = false
		reply.Term = rf.CurrentTerm
		rf.persist()

		return
	}
	if rf.CurrentTerm == args.Term &&
		rf.VoteFor != int64(args.PeerID) &&
		rf.VoteFor != -1 {
		reply.VoteSuccess = false
		reply.Term = rf.CurrentTerm
		rf.persist()

		return
	}
	if rf.CurrentTerm < args.Term {
		rf.CurrentTerm = args.Term
		rf.VoteFor = -1
		rf.persist()
		rf.State = Follower
	}

	if rf.IsOlder(args) {
		reply.VoteSuccess = false
		reply.Term = rf.CurrentTerm
		rf.persist()

		return
	}

	rf.VoteFor = int64(args.PeerID)
	reply.VoteSuccess = true
	reply.Term = rf.CurrentTerm
	rf.persist()

	rf.RefreshElectionTimeOut()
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

	index := 0
	term := 0
	isLeader := true
	rf.mu.Lock()
	defer rf.mu.Unlock()

	term = rf.CurrentTerm
	isLeader = (rf.State == Leader)
	if !isLeader {
		return 0, term, isLeader
	}
	newlog := LogEntry{rf.CurrentTerm, command}
	rf.Logs = append(rf.Logs, newlog)
	rf.persist()
	index = rf.lastIndex() // 这里不应该是lastIndex()吗？ 为什么是 -1？

	rf.hasLockLeaderAppendEntry()

	return index, term, isLeader
}

func (rf *Raft) hasLockLeaderAppendEntry() {

	var argsEntry AppendEntryArgs
	var argsSnapShot InstallSnapshotArgs
	appendPlans := make(map[int]AppendPlan, 0)

	argsEntry.Term = rf.CurrentTerm
	argsEntry.LeaderID = rf.me
	argsEntry.Entries = make([]LogEntry, 0)
	argsEntry.LastCommitedIndex = rf.commitIndex
	argsSnapShot.LastIncludedIndex = rf.LastIncludedIndex
	argsSnapShot.LastIncludedTerm = rf.LastIncludedTerm
	argsSnapShot.LeaderID = rf.me
	argsSnapShot.Term = rf.CurrentTerm
	argsSnapShot.Snapshot = rf.persister.ReadSnapshot()

	for i := range rf.peers {
		if rf.nextIndex[i] > rf.LastIncludedIndex {
			previndex := rf.nextIndex[i] - 1
			prevterm := rf.logTerm(previndex)
			entries := rf.Logs[rf.toSliceIndex(previndex+1):]
			newplan := AppendPlan{
				PrevLogIndex: previndex,
				PrevLogTerm:  prevterm,
				Entries:      entries,
			}
			appendPlans[i] = newplan
		}
	}
	rf.mu.Unlock()

	rf.LeaderAppendEntry(argsEntry, appendPlans, argsSnapShot)
	rf.mu.Lock()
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
	msg := raftapi.ApplyMsg{Killed: true}
	rf.applyCh <- msg
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

func (rf *Raft) GetVote(args RequestVoteArgs) {

	// 拉票
	count := 1
	for i, _ := range rf.peers {
		if i == rf.me {
			continue
		}

		go func(server int) {

			newargs := args
			var newreply RequestVoteReply
			ok := rf.sendRequestVote(server, &newargs, &newreply)
			if !ok {
				return
			}

			//检查newreply状态， 检查过程中需要加锁。 分为多情况：
			// 1. 一种情况是对端的任期比自己大， 那么变成Fllower， 然后停止选举。
			// 2. 二种情况是对端的任期与自己相等或者比自己小的情况。
			//    2.1 这种情况下， 要分情况讨论， 一种是args旧了， 那么直接停止选举， 判断count。
			//    2.2 第二种是args没旧， 仍旧和rf.CurrentTerm相同。那么就可以继续拉票
			rf.mu.Lock()
			defer rf.mu.Unlock()

			// args旧了
			if args.Term != rf.CurrentTerm || rf.State != Candidate {
				return
			}

			// args不旧， 但是拉票失败并且对方任期更大
			if newreply.VoteSuccess == false && newreply.Term > rf.CurrentTerm {
				rf.State = Follower
				rf.CurrentTerm = newreply.Term
				rf.VoteFor = -1
				rf.persist()
				rf.RefreshElectionTimeOut()
			}

			//拉票成功
			if newreply.VoteSuccess == true {
				count++
			}

			if args.Term == rf.CurrentTerm && rf.State == Candidate && count > (len(rf.peers)/2) {
				rf.State = Leader

				for i := range rf.peers {
					rf.nextIndex[i] = rf.lastIndex() + 1
					if i != rf.me {
						rf.matchIndex[i] = 0
					} else {
						rf.matchIndex[i] = rf.lastIndex()
					}
				}

				// fmt.Printf("%d is leader, commitindex is %d\n", rf.me, rf.commitIndex)
			}
		}(i)

	}
}

func (rf *Raft) commitUpdate() {
	lastIndex := rf.lastIndex()
	for N := lastIndex; N > rf.commitIndex; N-- {
		if rf.logTerm(N) != rf.CurrentTerm {
			continue
		}

		count := 1 // leader 自己
		for i := range rf.peers {
			if i == rf.me {
				continue
			}
			if rf.matchIndex[i] >= N {
				count++
			}
		}

		if count > len(rf.peers)/2 {

			rf.commitIndex = N

			// fmt.Printf("%d is leader, update commitindex is %d\n", rf.me, rf.commitIndex)
			break
		}
	}

}

func (rf *Raft) IsSnapshot(i int, p *labrpc.ClientEnd, newargs *InstallSnapshotArgs, newreply *InstallSnapshotReply) {
	ok := p.Call("Raft.InstallSnapshot", newargs, newreply)
	if !ok {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if newargs.Term != rf.CurrentTerm || rf.State != Leader {
		return
	}

	// 被压回
	if newreply.Success == false && newreply.Term > rf.CurrentTerm {
		rf.State = Follower
		rf.CurrentTerm = newreply.Term
		rf.VoteFor = -1
		rf.persist()
		rf.RefreshElectionTimeOut()
		return
	}
	rf.matchIndex[i] = newargs.LastIncludedIndex
	rf.nextIndex[i] = newargs.LastIncludedIndex + 1
}

func (rf *Raft) IsAppendEntry(i int, p *labrpc.ClientEnd, newargs *AppendEntryArgs, newreply *AppendEntryReply) {

	ok := p.Call("Raft.AppendEntry", newargs, newreply)
	if !ok {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()

	if newargs.Term != rf.CurrentTerm || rf.State != Leader {
		return
	}

	// 被压回
	if newreply.Success == false && newreply.Term > rf.CurrentTerm {
		rf.State = Follower
		rf.CurrentTerm = newreply.Term
		rf.VoteFor = -1
		rf.persist()
		rf.RefreshElectionTimeOut()
		return
	}

	// 日志不一致
	if newreply.Success == false {
		if newreply.ConflictTerm == -1 {
			rf.nextIndex[i] = newreply.ConflictIndex
		} else {
			last := -1
			for j := rf.lastIndex(); j >= rf.firstIndex(); j-- {
				if rf.logTerm(j) == newreply.ConflictTerm {
					last = j
					break
				}
			}
			if last == -1 {
				rf.nextIndex[i] = newreply.ConflictIndex
			} else {
				rf.nextIndex[i] = last + 1
			}
		}

		rf.hasLockIsAppendEntry(i, p)

		// fmt.Printf("%d nextindex--. cur is %d\n", i, rf.nextIndex[i])
	}
	if newreply.Success == true {
		rf.matchIndex[i] = newargs.PrevLogIndex + len(newargs.Entries)
		rf.nextIndex[i] = rf.matchIndex[i] + 1
		rf.commitUpdate()
	}

}

// 带锁进去， 带锁出来
func (rf *Raft) hasLockIsAppendEntry(i int, p *labrpc.ClientEnd) {
	if rf.nextIndex[i] <= rf.LastIncludedIndex {
		// 日志跟不上了， 获取快照
		var newargs InstallSnapshotArgs
		var newreply InstallSnapshotReply
		newargs.LastIncludedIndex = rf.LastIncludedIndex
		newargs.LastIncludedTerm = rf.LastIncludedTerm
		newargs.LeaderID = rf.me
		newargs.Term = rf.CurrentTerm
		newargs.Snapshot = rf.persister.ReadSnapshot()
		rf.mu.Unlock()

		// 无锁进去， 无锁出来
		rf.IsSnapshot(i, p, &newargs, &newreply)

	} else {
		//日志可以跟上， 获取日志
		var newargs AppendEntryArgs
		var newreply AppendEntryReply
		newargs.LeaderID = rf.me
		newargs.Term = rf.CurrentTerm
		newargs.LastCommitedIndex = rf.commitIndex
		newargs.PrevLogIndex = rf.nextIndex[i] - 1
		newargs.PrevLogTerm = rf.logTerm(newargs.PrevLogIndex)
		newargs.Entries = rf.Logs[rf.toSliceIndex(rf.nextIndex[i]):]

		rf.mu.Unlock()

		// 无锁进去， 无锁出来； 获取进入带锁递归
		rf.IsAppendEntry(i, p, &newargs, &newreply)
	}

	rf.mu.Lock()
}

func (rf *Raft) LeaderAppendEntry(appendArgs AppendEntryArgs,
	appendPlans map[int]AppendPlan,
	snapShotArgs InstallSnapshotArgs) {

	for i, p := range rf.peers {
		if i == rf.me {
			continue
		}

		// 拉票失败并且对方任期更大
		rf.mu.Lock()
		stale := appendArgs.Term != rf.CurrentTerm || rf.State != Leader
		rf.mu.Unlock()
		if stale {
			return
		}

		go func(i int, p *labrpc.ClientEnd) {
			plan, ok := appendPlans[i]
			if ok {
				// 走 AppendEntry
				newargs := appendArgs
				var newreply AppendEntryReply
				newargs.Entries = plan.Entries
				newargs.PrevLogIndex = plan.PrevLogIndex
				newargs.PrevLogTerm = plan.PrevLogTerm
				rf.IsAppendEntry(i, p, &newargs, &newreply)
			} else {
				// 走 Snapshot
				newargs := snapShotArgs
				var newreply InstallSnapshotReply
				rf.IsSnapshot(i, p, &newargs, &newreply)
			}

		}(i, p)

	}
}

func (rf *Raft) ticker() {
	for rf.killed() == false {
		// Your code here (3A)
		// Check if a leader election should be started.
		startElection := false
		sendHeartbrat := false

		rf.mu.Lock()
		var argsVote RequestVoteArgs
		var argsEntry AppendEntryArgs
		var argsSnapShot InstallSnapshotArgs
		appendPlans := make(map[int]AppendPlan, 0)

		switch rf.State {
		case Leader:
			sendHeartbrat = true

			argsEntry.Term = rf.CurrentTerm
			argsEntry.LeaderID = rf.me
			argsEntry.Entries = make([]LogEntry, 0)
			argsEntry.LastCommitedIndex = rf.commitIndex
			argsSnapShot.LastIncludedIndex = rf.LastIncludedIndex
			argsSnapShot.LastIncludedTerm = rf.LastIncludedTerm
			argsSnapShot.LeaderID = rf.me
			argsSnapShot.Term = rf.CurrentTerm
			argsSnapShot.Snapshot = rf.persister.ReadSnapshot()

			for i := range rf.peers {
				if rf.nextIndex[i] > rf.LastIncludedIndex {
					previndex := rf.nextIndex[i] - 1
					prevterm := rf.logTerm(previndex)
					entries := rf.Logs[rf.toSliceIndex(previndex+1):]
					newplan := AppendPlan{
						PrevLogIndex: previndex,
						PrevLogTerm:  prevterm,
						Entries:      entries,
					}
					appendPlans[i] = newplan
				}

			}
			// fmt.Printf("AppendEntry %d is curpeer:", rf.me)
			// for i := range rf.Logs {
			// 	fmt.Printf(" %v", rf.Logs[i])
			// }
			// fmt.Println()

		case Follower, Candidate:
			if time.Since(rf.LastHeard) > rf.ElectionTimeout {
				rf.State = Candidate
				rf.RefreshElectionTimeOut()
				rf.CurrentTerm++
				rf.VoteFor = int64(rf.me)
				rf.persist()
				startElection = true

				// args 里面的logindex都是逻辑下标
				argsVote.PeerID = rf.me
				argsVote.Term = rf.CurrentTerm
				argsVote.LastLogIndex = rf.lastIndex()
				argsVote.LastLogTerm = rf.logTerm(rf.lastIndex())
			}
		}

		rf.mu.Unlock()
		if startElection {
			rf.GetVote(argsVote)
		}
		if sendHeartbrat {
			rf.LeaderAppendEntry(argsEntry, appendPlans, argsSnapShot)
		}

		// pause for a random amount of time between 50 and 350
		// milliseconds.
		ms := 50 + (rand.Int63() % 300)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

// applyCh
func (rf *Raft) applyChannel() {
	for rf.killed() == false {
		rf.mu.Lock()

		if rf.lastApplied < rf.commitIndex {
			for i := rf.lastApplied + 1; i <= rf.commitIndex; i++ {
				msg := raftapi.ApplyMsg{}
				msg.CommandValid = true
				msg.Command = rf.logEntry(i).Command
				msg.CommandIndex = i
				rf.mu.Unlock()
				rf.applyCh <- msg
				rf.mu.Lock()
				i = max(i, rf.LastIncludedIndex+1)
				// fmt.Printf("%d is curpeer, applyindex is %d, command is %v\n",
				// 	rf.me, rf.lastApplied, msg.Command)
				rf.lastApplied = i
			}
		}

		rf.lastApplied = rf.commitIndex

		rf.mu.Unlock()
		// ms := 50 + (rand.Int63() % 300)
		// time.Sleep(time.Duration(ms) * time.Millisecond)
		time.Sleep(1 * time.Millisecond)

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
	rf.CurrentTerm = 0
	rf.State = Follower
	rf.VoteFor = -1
	rf.commitIndex = 0
	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))
	rf.RefreshElectionTimeOut()

	rf.applyCh = applyCh
	rf.LastIncludedIndex = 0
	rf.LastIncludedTerm = 0
	rf.Logs = []LogEntry{{Term: 0, Command: nil}}

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())
	rf.commitIndex = rf.LastIncludedIndex
	rf.lastApplied = rf.LastIncludedIndex

	// start ticker goroutine to start elections
	// log.Printf("make a server")
	go rf.ticker()
	go rf.applyChannel()

	return rf
}
