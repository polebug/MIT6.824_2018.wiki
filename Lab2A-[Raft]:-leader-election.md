> [Lab2 Raft content](http://nil.csail.mit.edu/6.824/2018/labs/lab-raft.html)  
> You should consult the [extended Raft paper](https://raft.github.io/raft.pdf) and [the Raft lecture notes](http://nil.csail.mit.edu/6.824/2018/notes/l-raft.txt).

## Lab2A 实验内容
> Implement **leader election** and **heartbeats** (AppendEntries RPCs with no log entries).   
> The goal for Part 2A is for a single leader to be elected, for the leader to remain the leader if there are no failures, and for a new leader to take over if the old leader fails or if packets to/from the old leader are lost. Run go test -run 2A to test your 2A code.

注意，`go test -run 2A`中包含了两个测试用例：  
1. `TestInitialElection2A`：模拟集群网络正常的情况
2. `TestReElection2A`：模拟节点与leader失去网络连接的情况

## Leader 选举的原理

论文中的 5.1 和 5.2 已把选举机制说的很明白了，这里做个简单翻译&总结。

<img src="./states.png" width = "445" height = "300" alt="Figure 4" align=center />

根据论文中的 Figure 4 状态转换图，可知`Follower`，`Candidate`，`Leader`三种状态的转换关系：

1. **初始时**，节点均为 `Follower`，它们从固定间隔（例如150-300毫秒）中随机一个选举超时时间(election timeouts)。

2. 如果第一个选举超时的 Follower 一直未收到 Leader 或 Candidate 的通信，那么它成为 `Candidate`，进入选举状态。它的 term + 1，投票给自己，并且向集群中的其他节点并行地发出投票请求(`RequestVote RPC`)。

3. 该节点的选举结果有三种情况：
    * **赢得选举，升为 `Leader`**。如果 Candidate 在同一任期内得到了大多数节点的票数(> 1/2)，则将赢得选举，成为 Leader，紧接着它给其他节点发送心跳消息(`empty AppendEntries RPC`)来阻止其他节点的选举；
    * **退为 `Follower`**。等待其他节点投票时，收到了另外一个自称 Leader 节点的心跳(`empty AppendEntries RPC`)。如果这个 Leader 的任期不低于自己的任期，则 Candidate 认为该 Leader 合法，并返回到 `Follower` 状态；否则，保持 Candidate 状态；
    * **投票无结果，开始新的一轮选举**。可能存在多个节点同时成为 Candidate，票数可能会分裂(split vote)，从而没有候选人能获得多数票。发生这种情况时，每个候选人都将增加其任期，并启动另一轮新的选举；

4. Leader 状态下，如果收到其他节点的 RPC 通信时发现有更高的任期，则回退到 `Follower` 状态。

## 实现

根据 Paper 和 Lab2A 中 Hints 的指引，可一步步的实现要求。

这里结合 Lab2A 的 Hints，简单解释代码：

### 定义 Raft 结构

> Form Hint:  
> Add any state you need to the Raft struct in raft.go. You'll also need to define a struct to hold information about each log entry. Your code should follow Figure 2 in the paper as closely as possible.

```golang
// Raft struct, reference raft paper's Figure 2
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *Persister          // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	state     int                 // current role

	// Persistent state on all servers: (Updated on stable storage before responding to RPCs)
	currentTerm int        // latest term server has seen (initialized to 0 on first boot, increases monotonically)
	votedFor    int        // candidateID that received vote in current term (or null if none)
	logs        []LogEntry // log entries

	// Volatile state on all servers:
	commitIndex int // index of highest log entry known to be committed (initialized to 0, increases monotonically)
	lastApplied int // index of highest log entry applied to state machine (initialized to 0, increases monotonically)

	// Volatile state on leaders: (Reinitialized after election)
	nextIndex  []int // index of the next log entry to send to that server (initialized to leader last log index + 1)
	matchIndex []int // index of highest log entry known to be replicated on server (initialized to 0, increases monotonically)

	// use to election
	electionST       int64 // election start timestamp
	electionDuration int64 // election duration
	count            int   // number of votes
}
```

### 选举投票

> From Hints:  
> 
> The paper's Section 5.2 mentions election timeouts in the range of 150 to 300 milliseconds. Such a range only makes sense if the leader sends heartbeats considerably more often than once per 150 milliseconds. Because the tester limits you to 10 heartbeats per second, you will have to use an election timeout larger than the paper's 150 to 300 milliseconds, but not too large, because then you may fail to elect a leader within five seconds.  
> 
> Fill in the `RequestVoteArgs` and `RequestVoteReply` structs. Modify `Make()` to create a background goroutine that will kick off leader election periodically by sending out RequestVote RPCs when it hasn't heard from another peer for a while. This way a peer will learn who is the leader, if there is already a leader, or become the leader itself. Implement the `RequestVote() RPC` handler so that servers will vote for one another.

**1. 完善 Make() 初始化**
```golang
// Make create a Raft server
func Make(
	peers []*labrpc.ClientEnd, // the ports of all the Raft servers, all the servers' peers[] arrays have the same order
	me int, // this server's port is peers[me]
	persister *Persister, // is a place for this server to save its persistent state, and also initially holds the most recent saved state
	applyCh chan ApplyMsg, // a channel on which the tester or service expects Raft to send ApplyMsg messages
) *Raft {
	// initialization
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	rf.SetFollower(0)
	rf.logs = make([]LogEntry, 0)

	rf.commitIndex = 0
	rf.lastApplied = 0

	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))

	// create a background goroutine that will kick off leader election periodically
	go rf.ElectionTimeOut()

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	return rf
}
```

**2. 实现 Follower 超时选举**

```golang
// ElectionTimeOut Followers election time out
// Raft uses randomized election timeouts to ensure that split votes are rare
// and that they are resolved quickly. To prevent split votes in the first place,
// election timeouts are chosen randomly from a fixed interval (e.g., 150–300ms).
// This spreads out the servers so that in most cases only a single server will time out;
// it wins the election and sends heartbeats before any other servers time out.
// The same mechanism is used to handle split votes. Each candidate restarts its randomized
// election timeout at the start of an election, and it waits for that timeout to elapse before
// starting the next election; this reduces the likelihood of another split vote in the new election.
func (rf *Raft) ElectionTimeOut() {
	for {
		// According to rf.electionST and rf.electionDuration,
		// judge whether the election is timed out every 10 milliseconds
		rf.mu.Lock()
		time.Sleep(time.Duration(10) * time.Millisecond)
		var duration = time.Now().UnixNano()/int64(time.Millisecond) - rf.electionST
		if duration >= rf.electionDuration {
			rf.mu.Unlock()
			break
		}
		rf.mu.Unlock()
	}

	// After the election timeout,
	// if the current node is Follower or Canidate, enter the election stage
	rf.mu.Lock()
	if rf.state == FOLLOWER || rf.state == CANDIDATE {
		rf.mu.Unlock()
		rf.StartElection()
		return
	}
	rf.mu.Unlock()
}

```

**3. 实现 Candidate 选举**

```golang
// StartElection Candidate start election
// According to the paper. begin an election:
// 1. transitions to candidate state.
// 2. issues `RequestVote RPCs in parallel` to each of the other servers in the cluster.
// 3. A candidate continues in this state until one of three things happens:
// (a) it wins the election,
// (b) another server establishes itself as leader, or
// (c) a period of time goes by with no winner.
func (rf *Raft) StartElection() {
	// log.Printf("[Election]: node = %v start\n", rf.me)

	rf.mu.Lock()
	rf.SetCandidate()
	
	var voteReq = RequestVoteArgs{
		Term:        rf.currentTerm,
		CandidateID: rf.me,
	}
	var (
		respChan = make(chan RequestVoteReply, len(rf.peers))
		wg sync.WaitGroup
		count = 1
	)
	rf.mu.Unlock()

	for idxPeer := range rf.peers {
		if idxPeer == rf.me {
			rf.InitElectionConf()
			continue
		}

		wg.Add(1)
	
		go func(server int, voteReq RequestVoteArgs) {
			defer wg.Done()

			var voteResp = RequestVoteReply{}
			if ok := rf.SendRequestVote(server, &voteReq, &voteResp); ok {
				respChan <- voteResp
			}
		}(idxPeer, voteReq)
	}

	go func() {
		wg.Wait()
		close(respChan)	
	}()

	for resp := range respChan {
		rf.mu.Lock()
		// 3.(a) results occur
		// A candidate wins an election if it receives votes from a majority of the servers in the full
		// cluster for the same term. Each server will vote for at most one candidate in a given term,
		// on a first-come-first-served basis. The majority rule ensures that at most one candidate can win the
		// election for a particular term (the Election Safety Property in Figure 3).
		// Once a candidate wins an election, it becomes `Leader`.
		if resp.VoteGranted {
			// receive a vote successful
			count++

			if count > len(rf.peers)/2 {
				rf.SetLeader()
				rf.mu.Unlock()

				// After being `Leader`, it then sends heartbeat messages to all of
				// the other servers to establish its authority and prevent new elections.
				go rf.SendHeartBeat()
				return
			}
		}

		// (b) results occur
		// If the leader’s term (another server claiming to be leader) is at least
		// as large as the candidate’s current term, then the `Candidate`
		// recognizes the leader as legitimate and returns to `Follower` state.
		if resp.Term > rf.currentTerm {
			rf.SetFollower(resp.Term)
			rf.mu.Unlock()
			go rf.ElectionTimeOut()
			return
		}
		rf.mu.Unlock()
	}

	// (c) results occur
	// The third possible outcome is that a candidate neither wins nor loses the election: 
	// if many followers become candidates at the same time, votes could be split so that
	// no candidate obtains a majority. When this happens, each candidate will time out and 
	// start a new election by incrementing its term and initiating another round of RequestVote RPCs. 
	log.Println("[WARNING] split vote!")
	rf.mu.Lock()
	rf.SetFollower(rf.currentTerm)
	rf.mu.Unlock()
	go rf.ElectionTimeOut()
}
```

PS: 论文中所说的三种情况都要涉及到，我一开始没注意 split vote 这种情况，导致第二个测试一直没通过


**4. 实现投票机制**

<img src="./requestVote.png" width = "340" height = "300" alt="Figure 2" align=center />

根据 Paper Figure 2，可完善 `RequestVoteArgs` 和 `RequestVoteReply` 定义：
```golang
// RequestVoteArgs define RequestVote RPC arguments structure.
type RequestVoteArgs struct {
	Term         int // candidate's term
	CandidateID  int // candidate requesting vote
	LastLogIndex int // index of candidate’s last log entry
	LastLogTerm  int // term of candidate’s last log entry
}

// RequestVoteReply define RequestVote RPC reply structure.
type RequestVoteReply struct {
	Term        int  // currentTerm, for candidate to update itself
	VoteGranted bool // true means candidate received vote
}
``` 

实现 RequestVote() RPC：
```golang
// RequestVote RPC invoked by candidates to gather votes
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Receiver implementation, reference raft paper's Figure 2:
	// 1. Reply false if args.term < rf.currentTerm (§5.1)
	// 2. If rf.votedFor is null or rf.candidateId, and candidate’s log is at
	// least as up-to-date as receiver’s log, grant vote (§5.2, §5.4)
	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if args.Term < rf.currentTerm {
		return
	}

	if args.Term > rf.currentTerm {	
		rf.SetFollower(args.Term)
	}

	if rf.votedFor == VOTE_NIL || rf.votedFor == args.CandidateID {
		reply.VoteGranted = true
		rf.votedFor = args.CandidateID
		rf.state = FOLLOWER
		rf.InitElectionConf()
		return
	}
}

// SendRequestVote send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// look at the comments in ../labrpc/labrpc.go for more details.
func (rf *Raft) SendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	// log.Printf("[RequestVote RPC]: candidate = %v, current_term = %v, req_node = %v, reply_voteGranted = %v \n", rf.me, rf.currentTerm, server, reply.VoteGranted)
	return ok
}
```


### 心跳

节点选举成功，成为 Leader 之后，需要立马向其他节点发送心跳，心跳是一个空的 AppendEntriesArgs

> From Hint:   
> To implement heartbeats, define an AppendEntries RPC struct (though you may not need all the arguments yet), and have the leader send them out periodically. Write an AppendEntries RPC handler method that resets the election timeout so that other servers don't step forward as leaders when one has already been elected.

<img src="./appendEntries.png" width = "300" height = "360" alt="Figure 2" align=center />

根据 Paper Figure 2，可完善 `AppendEntriesArgs` 和 `AppendEntriesReply` 定义：

```golang
// AppendEntriesArgs define AppendEntries RPC arguments structure.
type AppendEntriesArgs struct {
	Term         int        // leader's term
	LeaderID     int        // so follower can redirect clients
	PrevLogIndex int        // index of log entry immediately preceding new ones
	PrevLogTerm  int        // term of prevLogIndex entry
	LeaderCommit int        // leader’s commitIndex
	Logs         []LogEntry // log entries to store (empty for heartbeat; may send more than one for efficiency)
}

// AppendEntriesReply define AppendEntries RPC reply structure.
type AppendEntriesReply struct {
	Term    int  // currentTerm, for leader to update itself
	Success bool // true if follower contained entry matching prevLogIndex and prevLogTerm
}
```

实现 AppendEntries() RPC:  

```golang
// AppendEntries RPC Invoked by leader to replicate log entries (§5.3); also used as heartbeat (§5.2).
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	// Receiver implementation, reference raft paper's Figure 2:
	// 1. Reply false if term < currentTerm (§5.1)
	// 2. Reply false if log doesn’t contain an entry at prevLogIndex whose term matches prevLogTerm (§5.3)
	// 3. If an existing entry conflicts with a new one (same index but different terms),
	// delete the existing entry and all that follow it (§5.3)
	// 4. Append any new entries not already in the log
	// 5. If leaderCommit > commitIndex, set commitIndex = min(leaderCommit, index of last new entry)
	reply.Term = rf.currentTerm
	reply.Success = false

	if args.Term < rf.currentTerm {
		return
	}

	rf.SetFollower(args.Term)
	reply.Success = true
}

// SendAppendEntries send a AppendEntries RPC to a server.
func (rf *Raft) SendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	// log.Printf("[Heartbeat]: leader = %v, term = %v, server = %v", rf.me, rf.currentTerm, server)
	return ok
}
```

通过 goroutine 给其他节点并行发送心跳：

```golang
// SendHeartBeat new `Leader` sends heartbeat messages to all of the other servers
// to establish its authority and prevent new elections.
func (rf *Raft) SendHeartBeat() {
	var wg sync.WaitGroup

	for {
		rf.mu.Lock()
		if rf.state != LEADER {
			rf.mu.Unlock()
			return
		}	
		rf.mu.Unlock()

		for idxPeer := range rf.peers {
			if idxPeer == rf.me {
				rf.InitElectionConf()
				continue
			}

			wg.Add(1)
			
			go func(server int) {
				defer wg.Done()
				// send initial empty AppendEntries RPCs (heartbeat) to each server;
				// repeat during idle periods to prevent election timeouts
				for {
					rf.mu.Lock()
					var (
						appendReq = AppendEntriesArgs{
							LeaderID:     rf.me,
							Term:         rf.currentTerm,
							PrevLogIndex: 0,
							PrevLogTerm:  0,
							Logs:         nil,
						}
						appendResp = AppendEntriesReply{}
					)
					rf.mu.Unlock()

					rf.SendAppendEntries(server, &appendReq, &appendResp)

					rf.mu.Lock()
					if appendResp.Term > rf.currentTerm {
						rf.SetFollower(appendResp.Term)
						rf.mu.Unlock()
						return
					}

				}
			}(idxPeer)

		}
		
		go func() {
			wg.Wait()
		}()
	}
}
```

---

测试通过  
<img src="./passlab2A.png" width = "600" height = "100" alt="Figure 2" align=center />

