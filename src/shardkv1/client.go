package shardkv

//
// client code to talk to a sharded key/value service.
//
// the client uses the shardctrler to query for the current
// configuration and find the assignment of shards (keys) to groups,
// and then talks to the group that holds the key's shard.
//

import (
	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardctrler"
	"6.5840/shardkv1/shardgrp"
	tester "6.5840/tester1"
)

type Clerk struct {
	clnt *tester.Clnt
	sck  *shardctrler.ShardCtrler
	// You will have to modify this struct.
}

// The tester calls MakeClerk and passes in a shardctrler so that
// client can call it's Query method
func MakeClerk(clnt *tester.Clnt, sck *shardctrler.ShardCtrler) kvtest.IKVClerk {
	ck := &Clerk{
		clnt: clnt,
		sck:  sck,
	}
	// You'll have to add code here.
	return ck
}

// Get a key from a shardgrp.  You can use shardcfg.Key2Shard(key) to
// find the shard responsible for the key and ck.sck.Query() to read
// the current configuration and lookup the servers in the group
// responsible for key.  You can make a clerk for that group by
// calling shardgrp.MakeClerk(ck.clnt, servers).
func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	// You will have to modify this function.

	for {
		// fmt.Println("skv Get")
		// 1.先获取key所在的shared分片
		sharedid := shardcfg.Key2Shard(key)
		// fmt.Printf("shardkv Get\n")

		// 2.拿到shared所在的分片组id——》通过Query分片方法，
		_, svrs, ok := ck.sck.Query().Copy().GidServers(sharedid)
		if !ok {
			// 没有获取到分片组， 就是WrongGroup， 重试
			continue
		}

		// 3.通过分片组id拿到分片组
		gck := shardgrp.MakeClerk(ck.clnt, svrs)

		// 4.调用该分片组的Get方法， 处理方式具体为gck.Get
		value, version, err := gck.Get(key)
		if err == rpc.ErrWrongGroup {
			continue
		}
		//
		if err == rpc.OK || err == rpc.ErrNoKey {
			return value, version, err
		}

	}
}

// Put a key to a shard group.
func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	// You will have to modify this function.
	maybe := false
	for {
		sharedid := shardcfg.Key2Shard(key)
		// fmt.Printf("shardkv Put\n")

		//根据shared分片获取到server
		_, svrs, ok := ck.sck.Query().Copy().GidServers(sharedid)
		if !ok {
			return rpc.ErrWrongGroup
		}
		gck := shardgrp.MakeClerk(ck.clnt, svrs)

		err := gck.Put(key, value, version)
		if err == rpc.ErrWrongGroup {
			continue
		}
		if err == rpc.OK {
			return rpc.OK
		}
		if err == rpc.ErrVersion {
			if maybe == true {
				return rpc.ErrMaybe
			} else {
				return rpc.ErrVersion
			}
		}
		// 说明服务区一定工作， 并且可能插入了， 也可能没插入，设置maybe， 等待下次put， 可能返回version
		if err == rpc.ErrMaybe {
			return rpc.ErrMaybe
		}

		if err == rpc.ErrWrongLeader {
			maybe = true
		}
	}
}
