package kvsrv

import (
	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
	tester "6.5840/tester1"
)

type ClerMode int

const (
	ClerkNormal ClerMode = iota
	ClerkLease
)

type Clerk struct {
	clnt   *tester.Clnt
	server string

	CKID string

	Mode ClerMode
}

func MakeClerk(clnt *tester.Clnt, server string) kvtest.IKVClerk {
	ck := &Clerk{clnt: clnt, server: server}
	// You may add code here.
	ck.CKID = kvtest.RandValue(8)
	return ck
}

// Get fetches the current value and version for a key.  It returns
// ErrNoKey if the key does not exist. It keeps trying forever in the
// face of all other errors.
//
// You can send an RPC with code like this:
// ok := ck.clnt.Call(ck.server, "KVServer.Get", &args, &reply)
//
// The types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. Additionally, reply must be passed as a pointer.
func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	// fmt.Printf("start kvsrv Get\n")
	// defer fmt.Printf("done kvsrv Get\n")
	// You will have to modify this function.
	args := rpc.GetArgs{key}
	reply := rpc.GetReply{}
	isLease := (ck.Mode == ClerkLease)

	var ok bool
	for {
		ok = ck.clnt.Call(ck.server, "KVServer.Get", &args, &reply)
		if ok {
			break
		}
		if isLease {
			return "", 0, rpc.ErrFaied
		}
	}

	if reply.Err == rpc.ErrVersion {
		return "", 0, rpc.ErrVersion
	} else if reply.Err == rpc.ErrNoKey {
		return "", 0, rpc.ErrNoKey
	} else {
		return reply.Value, reply.Version, rpc.OK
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
// but the response was lost, and the Clerk doesn't know if
// the Put was performed or not.
//
// You can send an RPC with code like this:
// ok := ck.clnt.Call(ck.server, "KVServer.Put", &args, &reply)
//
// The types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. Additionally, reply must be passed as a pointer.
func (ck *Clerk) Put(key, value string, version rpc.Tversion) rpc.Err {
	// You will have to modify this function.
	args := rpc.PutArgs{key, value, version}
	reply := rpc.PutReply{}
	isLease := (ck.Mode == ClerkLease)

	var ok bool
	maybe := false
	for {
		// 什么情况下调用失败？ 只有当网络断连，故障的时候， 可能会调用失败
		// 此时设置maybe。 代表可能上一次已经put成功了， 只是没有正常返回
		ok = ck.clnt.Call(ck.server, "KVServer.Put", &args, &reply)
		//
		if ok {
			break
		}
		if isLease {
			return rpc.ErrFaied
		}

		maybe = true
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
		return rpc.OK
	}
}
