package shardgrp

import (
	"bytes"
	"sync"
	"sync/atomic"

	"6.5840/kvraft1/rsm"
	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
	tester "6.5840/tester1"
)

type KV struct {
	Key     string
	Value   string
	Version rpc.Tversion
}

type sharedState struct {
	Owned  bool
	Frozen bool
	Num    shardcfg.Tnum
	KVs    map[string]KV
}

type KVServer struct {
	me   int
	dead int32 // set by Kill()
	rsm  *rsm.RSM
	gid  tester.Tgid

	// Your code here
	mu      sync.Mutex
	shareds map[shardcfg.Tshid]*sharedState
}

func (kv *KVServer) DoOp(req any) any {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	// fmt.Print("\n\n\n\n")

	switch args := req.(type) {
	case shardrpc.FreezeShardArgs:

		// fmt.Println("freezeShard!!!!!!")
		reply := shardrpc.FreezeShardReply{}
		shard_id := args.Shard
		num := args.Num
		shardstate := kv.shareds[shard_id]
		oldnum := shardstate.Num

		w := new(bytes.Buffer)
		e := labgob.NewEncoder(w)
		e.Encode(shardstate.KVs)

		if oldnum > num {
			reply.Err = rpc.ErrWrongGroup
			return reply
		} else if oldnum == num {
			if shardstate.Owned == true && shardstate.Frozen == false {
				shardstate.Frozen = true
				kv.shareds[shard_id] = shardstate
				reply.State = w.Bytes()
				reply.Num = num
				reply.Err = rpc.OK
				return reply
			} else if shardstate.Owned == true && shardstate.Frozen == true {
				reply.State = w.Bytes()
				reply.Num = num
				reply.Err = rpc.OK
			} else {
				reply.Err = rpc.ErrWrongGroup
			}
			return reply
		} else {
			shardstate.Num = num
			shardstate.Frozen = true

			kv.shareds[shard_id] = shardstate
			reply.State = w.Bytes()
			reply.Err = rpc.OK
			reply.Num = num
			return reply

		}

	case shardrpc.InstallShardArgs:

		// fmt.Println("InstallShard!!!!!!")
		reply := shardrpc.InstallShardReply{}

		shard_id := args.Shard
		shardstate := kv.shareds[shard_id]
		oldnum := shardstate.Num
		newnum := args.Num

		// 从分片中拿出installreply
		bytestate := args.State
		w := bytes.NewBuffer(bytestate)
		d := labgob.NewDecoder(w)
		var kvvs map[string]KV
		d.Decode(&kvvs)

		if oldnum > newnum {
			// 这里rpc太老了, 已经被修改了组了
			reply.Err = rpc.ErrWrongGroup
			return reply
		} else if oldnum == newnum {
			// 第一个状态， 处于Freeze
			if shardstate.Owned == false && shardstate.Frozen == false {
				shardstate.Owned = true
				shardstate.Frozen = false
				shardstate.KVs = kvvs
				kv.shareds[shard_id] = shardstate
				reply.Err = rpc.OK
			} else if shardstate.Owned == true && shardstate.Frozen == false {
				reply.Err = rpc.OK
			} else {
				reply.Err = rpc.ErrWrongGroup
			}
			return reply
		} else {
			// 这里说明rpc调用成功， 将数据安装
			shardstate.Num = newnum
			shardstate.KVs = kvvs
			shardstate.Owned = true
			shardstate.Frozen = false
			kv.shareds[shard_id] = shardstate
			reply.Err = rpc.OK

		}

		return reply
	case shardrpc.DeleteShardArgs:
		// fmt.Println("DeleteShard!!!!!!")

		reply := shardrpc.DeleteShardReply{}
		shard_id := args.Shard
		num := args.Num
		shardstate := kv.shareds[shard_id]
		oldnum := shardstate.Num

		if oldnum > num {
			reply.Err = rpc.ErrWrongGroup
			return reply
		} else if oldnum == num {
			if shardstate.Owned == true && shardstate.Frozen == true {
				shardstate.KVs = map[string]KV{}
				shardstate.Owned = false
				shardstate.Frozen = false
				kv.shareds[shard_id] = shardstate

				reply.Err = rpc.OK

			} else if shardstate.Owned == false && shardstate.Frozen == false {
				reply.Err = rpc.OK
			} else {
				reply.Err = rpc.ErrWrongGroup
			}
			return reply
		} else if oldnum < num {
			shardstate.Num = num
			shardstate.Owned = false
			shardstate.Frozen = false
			shardstate.KVs = map[string]KV{}
			kv.shareds[shard_id] = shardstate

			reply.Err = rpc.OK
			return reply
		}

	case rpc.PutArgs:
		reply := rpc.PutReply{}
		curKey := args.Key
		shard_id := shardcfg.Key2Shard(args.Key)
		curVersion := args.Version

		if !kv.shareds[shard_id].Owned {
			reply.Err = rpc.ErrWrongGroup
			return reply
		}
		if kv.shareds[shard_id].Frozen {
			reply.Err = rpc.ErrWrongGroup
			return reply
		}

		skv, ok := kv.shareds[shard_id].KVs[curKey]
		if !ok {
			// 如果key不存在， 说明新插入
			if curVersion != 0 {
				// 新插入时， version必须为0
				reply.Err = rpc.ErrNoKey
			} else {
				skv.Key = curKey
				skv.Value = args.Value
				skv.Version = 1
				kv.shareds[shard_id].KVs[curKey] = skv
				reply.Err = rpc.OK

			}
		} else {
			// 否则就是更新
			if curVersion != skv.Version {
				// 更新时， version必须与原version一致
				reply.Err = rpc.ErrVersion
			} else {
				skv.Value = args.Value
				skv.Version++
				kv.shareds[shard_id].KVs[curKey] = skv
				reply.Err = rpc.OK
			}
		}
		// fmt.Println("DoOp return nil")

		return reply
	case rpc.GetArgs:
		reply := rpc.GetReply{}
		curKey := args.Key
		shard_id := shardcfg.Key2Shard(args.Key)
		// if args.Key == "k2" {
		// 	fmt.Printf("%v, %v\n", kv.shareds[shard_id].Owned, kv.shareds[shard_id].Frozen)
		// }
		if !kv.shareds[shard_id].Owned {
			reply.Err = rpc.ErrWrongGroup
			return reply
		}
		if kv.shareds[shard_id].Frozen {
			reply.Err = rpc.ErrWrongGroup
			return reply
		}

		skv, ok := kv.shareds[shard_id].KVs[curKey]
		if !ok {
			reply.Err = rpc.ErrNoKey
		} else {
			reply.Value = skv.Value
			reply.Version = skv.Version
			reply.Err = rpc.OK
		}
		// fmt.Println("DoOp return nil")

		return reply
	}
	// fmt.Println("DoOp return nil")

	return nil

}

func (kv *KVServer) Snapshot() []byte {

	return nil
}

func (kv *KVServer) Restore(data []byte) {
	// Your code here
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {

	err, rep := kv.rsm.Submit(*args)
	// fmt.Printf("%v\n", err)

	if err != rpc.OK {

		reply.Err = err
		return
	}
	if rep == nil {
		// 说明， 返回了OK，但是reply是nil
		panic("Submit returned OK with nil reply")
	}

	*reply = rep.(rpc.GetReply)
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {

	err, rep := kv.rsm.Submit(*args)
	// fmt.Printf("%v\n", err)

	if err != rpc.OK {

		reply.Err = err
		return
	}
	if rep == nil {
		panic("Submit returned OK with nil reply")
	}

	*reply = rep.(rpc.PutReply)
}

// Freeze the specified shard (i.e., reject future Get/Puts for this
// shard) and return the key/values stored in that shard.
func (kv *KVServer) FreezeShard(args *shardrpc.FreezeShardArgs, reply *shardrpc.FreezeShardReply) {
	err, rsp := kv.rsm.Submit(*args)

	if err != rpc.OK {
		reply.Err = err
		return
	}
	if rsp == nil {
		panic("Submit  OK with nil reply")
	}
	*reply = rsp.(shardrpc.FreezeShardReply)

	// Your code here
}

// Install the supplied state for the specified shard.
func (kv *KVServer) InstallShard(args *shardrpc.InstallShardArgs, reply *shardrpc.InstallShardReply) {
	err, rsp := kv.rsm.Submit(*args)

	if err != rpc.OK {
		reply.Err = err
		return
	}
	if rsp == nil {
		panic("Submit  OK with nil reply")
	}
	*reply = rsp.(shardrpc.InstallShardReply)

	// Your code here
}

// Delete the specified shard.
func (kv *KVServer) DeleteShard(args *shardrpc.DeleteShardArgs, reply *shardrpc.DeleteShardReply) {
	err, rsp := kv.rsm.Submit(*args)

	if err != rpc.OK {
		reply.Err = err
		return
	}
	if rsp == nil {
		panic("Submit  OK with nil reply")
	}
	*reply = rsp.(shardrpc.DeleteShardReply)

	// Your code here
}

// the tester calls Kill() when a KVServer instance won't
// be needed again. for your convenience, we supply
// code to set rf.dead (without needing a lock),
// and a killed() method to test rf.dead in
// long-running loops. you can also add your own
// code to Kill(). you're not required to do anything
// about this, but it may be convenient (for example)
// to suppress debug output from a Kill()ed instance.
func (kv *KVServer) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
	// Your code here, if desired.
}

func (kv *KVServer) killed() bool {
	z := atomic.LoadInt32(&kv.dead)
	return z == 1
}

// StartShardServerGrp starts a server for shardgrp `gid`.
//
// StartShardServerGrp() and MakeRSM() must return quickly, so they should
// start goroutines for any long-running work.
func StartServerShardGrp(servers []*labrpc.ClientEnd, gid tester.Tgid, me int, persister *tester.Persister, maxraftstate int) []tester.IService {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})
	labgob.Register(shardrpc.FreezeShardArgs{})
	labgob.Register(shardrpc.InstallShardArgs{})
	labgob.Register(shardrpc.DeleteShardArgs{})
	labgob.Register(rsm.Op{})

	isgid1 := false
	if gid == shardcfg.Gid1 {
		isgid1 = true
	}

	kv := &KVServer{gid: gid, me: me}
	kv.shareds = make(map[shardcfg.Tshid]*sharedState)
	for i := 0; i < shardcfg.NShards; i++ {
		s := shardcfg.Tshid(i)
		kv.shareds[s] = &sharedState{
			Owned:  isgid1,
			Frozen: false,
			Num:    0,
			KVs:    make(map[string]KV),
		}

	}
	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)
	// fmt.Println("yes")

	return []tester.IService{kv, kv.rsm.Raft()}
}
