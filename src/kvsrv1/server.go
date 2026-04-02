package kvsrv

import (
	"log"
	"sync"

	"6.5840/kvsrv1/rpc"
	"6.5840/labrpc"
	tester "6.5840/tester1"
)

const Debug = false

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf(format, a...)
	}
	return
}

type KV struct {
	Key     string
	Value   string
	Version rpc.Tversion
}

type KVServer struct {
	mu   sync.Mutex
	KVs_ map[string]KV
	// Your definitions here.
}

func MakeKVServer() *KVServer {
	kv := &KVServer{}
	kv.KVs_ = make(map[string]KV)

	// Your code here.
	return kv
}

// Get returns the value and version for args.Key, if args.Key
// exists. Otherwise, Get returns ErrNoKey.
func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	// Your code here.
	KV, ok := kv.KVs_[args.Key]
	if ok {
		reply.Version = KV.Version
		reply.Value = KV.Value
		reply.Err = rpc.OK
	} else {
		reply.Err = rpc.ErrNoKey
	}

}

// Update the value for a key if args.Version matches the version of
// the key on the server. If versions don't match, return ErrVersion.
// If the key doesn't exist, Put installs the value if the
// args.Version is 0, and returns ErrNoKey otherwise.
func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	curKey := args.Key
	Kv, ok := kv.KVs_[curKey]
	if !ok {
		if args.Version != 0 {
			reply.Err = rpc.ErrNoKey
			return
		}
		item := KV{}
		item.Key = args.Key
		item.Value = args.Value
		item.Version = 1
		kv.KVs_[item.Key] = item
		reply.Err = rpc.OK
		return
	}
	//可以更新
	if args.Version == Kv.Version {
		Kv.Value = args.Value
		Kv.Version++
		kv.KVs_[curKey] = Kv
		reply.Err = rpc.OK
		//版本不同， 不可以更新
	} else {
		reply.Err = rpc.ErrVersion
	}
}

// You can ignore Kill() for this lab
func (kv *KVServer) Kill() {
}

// You can ignore all arguments; they are for replicated KVservers
func StartKVServer(ends []*labrpc.ClientEnd, gid tester.Tgid, srv int, persister *tester.Persister) []tester.IService {
	kv := MakeKVServer()
	return []tester.IService{kv}
}
