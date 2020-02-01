> [Lab2 Raft content](http://nil.csail.mit.edu/6.824/2018/labs/lab-raft.html)  
> You should consult the [extended Raft paper](https://raft.github.io/raft.pdf) and [the Raft lecture notes](http://nil.csail.mit.edu/6.824/2018/notes/l-raft.txt).

## Lab2A 实验内容
> Implement **leader election** and **heartbeats** (AppendEntries RPCs with no log entries).   
> The goal for Part 2A is for a single leader to be elected, for the leader to remain the leader if there are no failures, and for a new leader to take over if the old leader fails or if packets to/from the old leader are lost. Run go test -run 2A to test your 2A code.

注意，`go test -run 2A`中包含了两个测试用例：  
1. `TestInitialElection2A`：在集群正常的情况下，模拟选举
2. `TestReElection2A`：在集群网络出现问题的情况下，模拟选举

以下分别根据 **leader election** 和 **heartbeats** 的原理以及实现进行说明。

## Part I: leader election

### 选举流程
论文中的 5.1 和 5.2 已把选举机制说的很明白了，这里做个简单翻译&总结。

![Figure 4 From Paper]()
根据论文中的 Figure 4 状态转换图，可知`Follower`，`Candidate`，`Leader`三种状态的转换关系：

1. **初始时**，节点均为 `Follower`，它们从固定间隔（例如150-300毫秒）中随机一个选举超时时间(election timeouts)。

2. 第一个选举超时的 Follower 成为 `Candidate`，它的 term + 1，投票给自己，并且向集群中的其他节点并行地发出投票请求(`RequestVote RPC`)。

3. 在选举期间，Candidate 可能会有三种转换：
    * 赢得选举，升为 `Leader`。如果 Candidate 在同一任期内得到了大多数节点的票数(> 1/2)，则将赢得选举，成为 Leader，紧接着它给其他节点发送心跳消息(`empty AppendEntries RPC`)来阻止其他节点的选举。
    * 退为 `Follower`。等待其他节点投票时，收到了另外一个自称 Leader 节点的心跳，



### 代码实现

## Part II: heartbeats


