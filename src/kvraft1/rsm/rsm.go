package rsm

import (
	"math/rand"
	"sync"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/labrpc"
	raft "6.5840/raft1"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

var useRaftStateMachine bool // to plug in another raft besided raft1

type Op struct {
	// Your definitions here.
	// Field names must start with capital letters,
	// otherwise RPC will break.
	Me  int
	Id  int64
	Req any
}
type WaitResult struct {
	Msg raftapi.ApplyMsg
	Rep any
}

// A server (i.e., ../server.go) that wants to replicate itself calls
// MakeRSM and must implement the StateMachine interface.  This
// interface allows the rsm package to interact with the server for
// server-specific operations: the server must implement DoOp to
// execute an operation (e.g., a Get or Put request), and
// Snapshot/Restore to snapshot and restore the server's state.
type StateMachine interface {
	DoOp(any) any
	Snapshot() []byte
	Restore([]byte)
}

type RSM struct {
	mu           sync.Mutex
	me           int
	rf           raftapi.Raft
	applyCh      chan raftapi.ApplyMsg
	maxraftstate int // snapshot if log grows this big
	sm           StateMachine
	// Your definitions here.
	waiters map[int]chan WaitResult
	done    chan bool
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant key/value service.
//
// me is the index of the current server in servers[].
//
// the k/v server should store snapshots through the underlying Raft
// implementation, which should call persister.SaveStateAndSnapshot() to
// atomically save the Raft state along with the snapshot.
// The RSM should snapshot when Raft's saved state exceeds maxraftstate bytes,
// in order to allow Raft to garbage-collect its log. if maxraftstate is -1,
// you don't need to snapshot.
//
// MakeRSM() must return quickly, so it should start goroutines for
// any long-running work.
func MakeRSM(servers []*labrpc.ClientEnd, me int, persister *tester.Persister, maxraftstate int, sm StateMachine) *RSM {
	rsm := &RSM{
		me:           me,
		maxraftstate: maxraftstate,
		applyCh:      make(chan raftapi.ApplyMsg),
		sm:           sm,
		waiters:      make(map[int]chan WaitResult),
		done:         make(chan bool),
	}

	snapshot := persister.ReadSnapshot()
	sm.Restore(snapshot)

	if !useRaftStateMachine {
		// 使用lab3实现的Raft状态机
		rsm.rf = raft.Make(servers, me, persister, rsm.applyCh)
		go func() {
			for msg := range rsm.applyCh {
				if msg.Killed {
					close(rsm.done)
					return
				}

				if msg.CommandValid {
					op := msg.Command.(Op)
					rep := rsm.sm.DoOp(op.Req)

					// 这里必须先获取一下rsm， 不然可能waiters[index]没有创建
					rsm.mu.Lock()

					ch, ok := rsm.waiters[msg.CommandIndex]
					rsm.mu.Unlock()

					// fmt.Printf("%v, %v, %v\n\n", ch, ok, rep)
					if ok && ch != nil {

						ch <- WaitResult{msg, rep}
					}

					if rsm.maxraftstate != -1 &&
						rsm.rf.PersistBytes() > maxraftstate {
						snapshot := rsm.sm.Snapshot()
						rsm.rf.Snapshot(msg.CommandIndex, snapshot)
					}
				} else if msg.SnapshotValid {
					snapshot := msg.Snapshot
					rsm.sm.Restore(snapshot)
				}

			}
		}()
	} else {
		// 使用其他共识算法状态机
	}

	return rsm
}

func (rsm *RSM) Raft() raftapi.Raft {
	return rsm.rf
}

// Submit a command to Raft, and wait for it to be committed.  It
// should return ErrWrongLeader if client should find new leader and
// try again.
func (rsm *RSM) Submit(req any) (rpc.Err, any) {

	// Submit creates an Op structure to run a command through Raft;
	// for example: op := Op{Me: rsm.me, Id: id, Req: req}, where req
	// is the argument to Submit and id is a unique id for the op.
	id := rand.Int63()

	op := Op{Me: rsm.me, Id: id, Req: req}

	// 这里有一个问题， 就是如果一个节点被分区到了小区， 他自己认为自己还是leader，于是start了100条。
	// 但是永远无法commit， 大区的commit了1条。
	// 此时即便小区合并了大区， 小区的leader不再是leader了，
	// 他也只会commit一个。 之后的99条永远卡住了。
	rsm.mu.Lock()
	index, term, isLeader := rsm.rf.Start(op)
	if !isLeader {
		// 不是leader， 直接返回错误不是leader， 没有返回值
		rsm.mu.Unlock()

		return rpc.ErrWrongLeader, nil
	}
	ch := make(chan WaitResult, 1)
	rsm.waiters[index] = ch
	rsm.mu.Unlock()

	// 什么情况下可以将rsm的index处的管道删除，
	// 当确定， 自己不是leader了， 那么说明提交失败， 输了， 返回输了。
	// 或者，当index收到了op， 并且给自己发过来了。
	// 		如果 并且op.Id == op2.Id， 说明start的理论上被自己提交了。
	// 		否则 否则不等的话， 就说明自己不是leader， 输了
	// 所以这里的情况是， 其实只要自己收到了ch， 说明自己创建了index处的管道，
	// 并且尚未失去leader， 可以检查一下是否是自己提交的。
	defer func() {
		rsm.mu.Lock()
		delete(rsm.waiters, index)
		rsm.mu.Unlock()
	}()

	for {
		select {
		case wr := <-ch:
			op2 := wr.Msg.Command.(Op) // 获取Command

			//查看op2是否是当前rsm提交的op
			if op.Id == op2.Id {
				// 如果相等， 说明可以提交
				return rpc.OK, wr.Rep
			} else {

				// 如果不等， 说明输了， 不能提交; ##暂时先返回rpc.ErrWrongLeader
				return rpc.ErrWrongLeader, nil
			}

		case <-time.After(20 * time.Millisecond):
			curTerm, isleader := rsm.rf.GetState()
			if !isleader || curTerm != term {

				// 不是领导者
				return rpc.ErrWrongLeader, nil
			}
		case <-rsm.done:
			return rpc.ErrWrongLeader, nil
		}

	}
}
