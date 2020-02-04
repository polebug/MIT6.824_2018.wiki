> [Lab2 Raft content](http://nil.csail.mit.edu/6.824/2018/labs/lab-raft.html)    
> You should consult the [extended Raft paper](https://raft.github.io/raft.pdf) and [the Raft lecture notes](http://nil.csail.mit.edu/6.824/2018/notes/l-raft.txt).

## Lab2B 实验内容

> We want Raft to **keep a consistent, replicated log of operations**. A call to `Start()` at the leader starts the process of adding a new operation to the log; the leader sends the new operation to the other servers in `AppendEntries RPCs`.  
> 
> Implement the leader and follower code to append new log entries. This will involve implementing `Start()`, completing the `AppendEntries RPC` structs, sending them, fleshing out the AppendEntry RPC handler, and advancing the `commitIndex` at the leader. Your first goal should be to pass the `TestBasicAgree2B()` test (in `test_test.go`). Once you have that working, you should get all the 2B tests to pass (`go test -run 2B`).

