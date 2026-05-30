package kvraft

import (
	"bytes"
	"log"
	"sync"
	"sync/atomic"

	"6.5840/kvraft1/rsm"
	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	tester "6.5840/tester1"
)

type KV struct {
	Key     string
	Value   string
	Version rpc.Tversion
}

type KVServer struct {
	me   int
	dead int32 // set by Kill()
	rsm  *rsm.RSM

	// Your definitions here.
	mu  sync.Mutex
	KVs map[string]KV
}

// To type-cast req to the right type, take a look at Go's type switches or type
// assertions below:
//
// https://go.dev/tour/methods/16
// https://go.dev/tour/methods/15
func (kv *KVServer) DoOp(req any) any {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	switch args := req.(type) {

	case rpc.PutArgs:

		reply := rpc.PutReply{}
		curKey := args.Key
		curVersion := args.Version
		skv, ok := kv.KVs[curKey]
		if !ok {
			// 如果key不存在， 说明新插入
			if curVersion != 0 {
				// 新插入时， version必须为0
				reply.Err = rpc.ErrNoKey
			} else {
				skv.Key = curKey
				skv.Value = args.Value
				skv.Version = 1
				kv.KVs[curKey] = skv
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
				kv.KVs[curKey] = skv
				reply.Err = rpc.OK
			}
		}
		return reply
	case rpc.GetArgs:
		reply := rpc.GetReply{}
		curKey := args.Key
		skv, ok := kv.KVs[curKey]
		if !ok {
			reply.Err = rpc.ErrNoKey
		} else {
			reply.Value = skv.Value
			reply.Version = skv.Version
			reply.Err = rpc.OK
		}
		return reply
	}
	return nil
}

func (kv *KVServer) Snapshot() []byte {
	// Your code here
	kv.mu.Lock()
	defer kv.mu.Unlock()
	mp := kv.KVs
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(mp)
	raftstate := w.Bytes()
	return raftstate
}

func (kv *KVServer) Restore(data []byte) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	// 如果data为空
	if len(data) == 0 {
		return
	}

	// 如果data不为空
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var mp map[string]KV
	if d.Decode(&mp) != nil {
		log.Fatalf("kv restore decode err\n")
		// 解析出错
	} else {
		kv.KVs = mp
	}
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	// Your code here. Use kv.rsm.Submit() to submit args
	// You can use go's type casts to turn the any return value
	// of Submit() into a GetReply: rep.(rpc.GetReply)

	err, rsp := kv.rsm.Submit(*args)

	if err != rpc.OK {
		reply.Err = err
		return
	}
	if rsp == nil {
		panic("Submit returned OK with nil reply")
	}
	*reply = rsp.(rpc.GetReply)
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	// Your code here. Use kv.rsm.Submit() to submit args
	// You can use go's type casts to turn the any return value
	// of Submit() into a PutReply: rep.(rpc.PutReply)

	err, rsp := kv.rsm.Submit(*args)

	if err != rpc.OK {
		reply.Err = err
		return
	}
	if rsp == nil {
		panic("Submit returned OK with nil reply")
	}
	*reply = rsp.(rpc.PutReply)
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

// StartKVServer() and MakeRSM() must return quickly, so they should
// start goroutines for any long-running work.
func StartKVServer(servers []*labrpc.ClientEnd, gid tester.Tgid, me int, persister *tester.Persister, maxraftstate int) []tester.IService {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(rsm.Op{})
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})

	kv := &KVServer{me: me, KVs: make(map[string]KV)}

	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)
	// You may need initialization code here.
	return []tester.IService{kv, kv.rsm.Raft()}
}
