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
![Figure 4 From Paper]()

论文中的 5.1 和 5.2 已说的很明白，这里做个简单总结

### 代码实现

## Part II: heartbeats


