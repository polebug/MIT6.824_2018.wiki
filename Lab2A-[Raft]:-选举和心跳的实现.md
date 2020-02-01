> [Lab2 Raft content](http://nil.csail.mit.edu/6.824/2018/labs/lab-raft.html)  
> You should consult the [extended Raft paper](https://raft.github.io/raft.pdf) and [the Raft lecture notes](http://nil.csail.mit.edu/6.824/2018/notes/l-raft.txt).

## Lab2A 实验内容
> Implement **leader election** and **heartbeats** (AppendEntries RPCs with no log entries).   
> The goal for Part 2A is for a single leader to be elected, for the leader to remain the leader if there are no failures, and for a new leader to take over if the old leader fails or if packets to/from the old leader are lost. Run go test -run 2A to test your 2A code.

注意，`go test -run 2A`中包含了两个测试用例：  
1. `TestInitialElection2A`：模拟集群网络正常的情况
2. `TestReElection2A`：模拟集群网络出现问题的情况

以下分别根据 **leader election** 和 **heartbeats** 的原理以及实现进行说明。

## Part I: leader election

### 原理
论文中的 5.1 和 5.2 已把选举机制说的很明白了，这里做个简单翻译&总结。

![Figure 4 From Paper]()  
根据论文中的 Figure 4 状态转换图，可知`Follower`，`Candidate`，`Leader`三种状态的转换关系：

1. **初始时**，节点均为 `Follower`，它们从固定间隔（例如150-300毫秒）中随机一个选举超时时间(election timeouts)。

2. 如果第一个选举超时的 Follower 一直未收到 Leader 或 Candidate 的通信，那么它成为 `Candidate`，进入选举状态。它的 term + 1，投票给自己，并且向集群中的其他节点并行地发出投票请求(`RequestVote RPC`)。

3. 该节点的选举结果有三种情况：
    * **赢得选举，升为 `Leader`**。如果 Candidate 在同一任期内得到了大多数节点的票数(> 1/2)，则将赢得选举，成为 Leader，紧接着它给其他节点发送心跳消息(`empty AppendEntries RPC`)来阻止其他节点的选举；
    * **退为 `Follower`**。等待其他节点投票时，收到了另外一个自称 Leader 节点的心跳(`empty AppendEntries RPC`)。如果这个 Leader 的任期不低于自己的任期，则 Candidate 认为该 Leader 合法，并返回到 `Follower` 状态；否则，保持 Candidate 状态；
    * **投票无结果，开始新的一轮选举**。可能存在多个节点同时成为 Candidate，票数可能会分裂，从而没有候选人能获得多数票。发生这种情况时，每个候选人都将增加其任期，并启动另一轮新的选举；

4. Leader 状态下，如果收到其他节点的 RPC 通信时发现有更高的任期，则回退到 `Follower` 状态。



### 代码实现

## Part II: heartbeats


