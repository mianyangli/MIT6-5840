package kvraft

import (
	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
	tester "6.5840/tester1"
)

type Clerk struct {
	clnt    *tester.Clnt
	servers []string
	// You will have to modify this struct.

	CKID       []string
	lastLeader int
}

func MakeClerk(clnt *tester.Clnt, servers []string) kvtest.IKVClerk {
	ck := &Clerk{clnt: clnt, servers: servers}
	ck.CKID = make([]string, len(servers))
	// You'll have to add code here.
	for i, _ := range servers {
		ck.CKID[i] = kvtest.RandValue(8)
	}

	return ck
}

// Get fetches the current value and version for a key.  It returns
// ErrNoKey if the key does not exist. It keeps trying forever in the
// face of all other errors.
//
// You can send an RPC to server i with code like this:
// ok := ck.clnt.Call(ck.servers[i], "KVServer.Get", &args, &reply)
//
// The types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. Additionally, reply must be passed as a pointer.
func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {

	// You will have to modify this function.
	args := rpc.GetArgs{Key: key}
	reply := rpc.GetReply{}
	i := ck.lastLeader
	for {
		newreply := rpc.GetReply{}
		ok := ck.clnt.Call(ck.servers[i], "KVServer.Get", &args, &newreply)
		reply = newreply
		if ok && (reply.Err == rpc.OK || reply.Err == rpc.ErrNoKey) {
			break
		}
		i = (i + 1) % len(ck.servers)
	}
	if reply.Err == rpc.OK {
		ck.lastLeader = i
		return reply.Value, reply.Version, rpc.OK
	} else {
		return "", 0, rpc.ErrNoKey
	}
}

// Put updates key with value only if the version in the
// request matches the version of the key at the server.  If the
// versions numbers don't match, the server should return
// ErrVersion.  If Put receives an ErrVersion on its first RPC, Put
// should return ErrVersion, since the Put was definitely not
// performed at the server. If the server returns ErrVersion on a
// resend RPC, then Put must return ErrMaybe to the application, since
// its earlier RPC might have been processed by the server successfully
// but the response was lost, and the the Clerk doesn't know if
// the Put was performed or not.
//
// You can send an RPC to server i with code like this:
// ok := ck.clnt.Call(ck.servers[i], "KVServer.Put", &args, &reply)
//
// The types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. Additionally, reply must be passed as a pointer.
func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	// You will have to modify this function.
	args := rpc.PutArgs{Key: key, Value: value, Version: version}
	reply := rpc.PutReply{}
	i := ck.lastLeader
	var maybe bool = false
	for {
		newreply := rpc.PutReply{}

		ok := ck.clnt.Call(ck.servers[i], "KVServer.Put", &args, &newreply)
		reply = newreply
		if ok && (reply.Err == rpc.ErrVersion ||
			reply.Err == rpc.ErrNoKey ||
			reply.Err == rpc.OK) {
			break
		}
		maybe = true
		i = (i + 1) % len(ck.servers)
	}

	if reply.Err == rpc.ErrVersion {
		// 如果version， 说明put的时候，有可能重复put，versionput复使用, 也有可能没out成功，无法判断；
		// 或者单纯putversion不匹配
		// 如果是第一种情况， 也就是Call调用失败过， maybe被设置过， 此时返回Maybe
		// 第二种情况单纯Version不匹配
		if maybe == true {
			return rpc.ErrMaybe
		}
		return rpc.ErrVersion
	} else if reply.Err == rpc.ErrNoKey {
		// put的时候， 不存在， 并且也不是插入version， 是更新version。
		// 断连同样可以确定是否是NoKey
		return rpc.ErrNoKey
	} else {
		ck.lastLeader = i
		return rpc.OK
	}

}
