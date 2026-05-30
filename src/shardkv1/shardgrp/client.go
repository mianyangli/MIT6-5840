package shardgrp

import (
	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
	tester "6.5840/tester1"
)

type Clerk struct {
	clnt    *tester.Clnt
	servers []string
	// You will have to modify this struct.
}

func MakeClerk(clnt *tester.Clnt, servers []string) *Clerk {
	ck := &Clerk{clnt: clnt, servers: servers}
	return ck
}

func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	// fmt.Printf("start shardgrp Get\n")
	// defer fmt.Printf("done shardgrp Get\n")

	Getargs := rpc.GetArgs{Key: key}
	i := 0
	length := len(ck.servers)
	for {
		Getreply := rpc.GetReply{}

		ok := ck.clnt.Call(ck.servers[i], "KVServer.Get", &Getargs, &Getreply)
		// fmt.Printf("%v, %v, %v, %v\n", ok, key, Getreply.Err)

		if ok && Getreply.Err == rpc.ErrNoKey {
			return "", 0, Getreply.Err
		} else if ok && Getreply.Err == rpc.OK {
			return Getreply.Value, Getreply.Version, Getreply.Err
		} else if ok && Getreply.Err == rpc.ErrWrongGroup {
			return "", 0, Getreply.Err
		} else {
			i = (i + 1) % length
			// fmt.Printf("%v, %v\n\n", i, length)
			if i == 0 {
				return "", 0, rpc.ErrWrongGroup

			}
		}
	}
}

func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	// fmt.Printf("start shardgrp Put\n")
	// defer fmt.Printf("done shardgrp Put\n")

	// Your code
	Putargs := rpc.PutArgs{Key: key, Value: value, Version: version}
	i := 0
	length := len(ck.servers)
	maybe := false
	for {
		Putreply := rpc.PutReply{}

		ok := ck.clnt.Call(ck.servers[i], "KVServer.Put", &Putargs, &Putreply)
		// fmt.Printf("%v, %v, %v, %v\n", ok, key, Putreply.Err)

		if ok && Putreply.Err == rpc.OK {
			return Putreply.Err
		} else if ok && Putreply.Err == rpc.ErrNoKey {
			return Putreply.Err
		} else if ok && Putreply.Err == rpc.ErrVersion {
			if maybe == true {
				return rpc.ErrMaybe
			} else {
				return rpc.ErrVersion
			}
		} else if ok && Putreply.Err == rpc.ErrWrongLeader {
			i = (i + 1) % length
			if i == 0 {
				if maybe == true {
					return rpc.ErrMaybe
				} else {
					return rpc.ErrWrongGroup
				}
			}
		} else if ok && Putreply.Err == rpc.ErrWrongGroup {
			return Putreply.Err
		} else if !ok {
			i = (i + 1) % length
			maybe = true

			if i == 0 {
				return rpc.ErrMaybe
			}
		}
	}
}

func (ck *Clerk) FreezeShard(s shardcfg.Tshid, num shardcfg.Tnum) ([]byte, rpc.Err) {
	// fmt.Printf("start shardgrp FreezeShard\n")
	// defer fmt.Printf("done shardgrp FreezeShard\n")

	// Your code
	freeargs := shardrpc.FreezeShardArgs{Shard: s, Num: num}
	i := 0
	length := len(ck.servers)
	maybe := false
	for {
		freereply := shardrpc.FreezeShardReply{}

		ok := ck.clnt.Call(ck.servers[i], "KVServer.FreezeShard", &freeargs, &freereply)

		if ok && freereply.Err == rpc.OK {
			return freereply.State, freereply.Err
		} else if ok && freereply.Err == rpc.ErrWrongGroup {
			return nil, rpc.ErrWrongGroup
		} else if ok && freereply.Err == rpc.ErrWrongLeader {
			i = (i + 1) % length
			if i == 0 {
				if maybe == false {
					return nil, rpc.ErrWrongGroup
				} else {
					return nil, rpc.ErrMaybe
				}
			}
		} else if !ok {
			maybe = true
			i = (i + 1) % length
			if i == 0 {
				return nil, rpc.ErrMaybe
			}
		}
	}
}

func (ck *Clerk) InstallShard(s shardcfg.Tshid, state []byte, num shardcfg.Tnum) rpc.Err {
	// fmt.Printf("start shardgrp InstallShard\n")
	// defer fmt.Printf("done shardgrp InstallShard\n")

	// Your code
	installargs := shardrpc.InstallShardArgs{Shard: s, State: state, Num: num}
	i := 0

	maybe := false
	length := len(ck.servers)
	for {
		installreply := shardrpc.InstallShardReply{}

		ok := ck.clnt.Call(ck.servers[i], "KVServer.InstallShard", &installargs, &installreply)

		if ok && installreply.Err == rpc.OK {
			return installreply.Err
		} else if ok && installreply.Err == rpc.ErrWrongGroup {
			return rpc.ErrWrongGroup
		} else if ok && installreply.Err == rpc.ErrWrongLeader {
			i = (i + 1) % length
			if i == 0 {
				if maybe == false {
					return rpc.ErrWrongGroup
				} else {
					return rpc.ErrMaybe
				}
			}
		} else if !ok {
			maybe = true
			i = (i + 1) % length
			if i == 0 {
				return rpc.ErrMaybe
			}
		}
	}
}

func (ck *Clerk) DeleteShard(s shardcfg.Tshid, num shardcfg.Tnum) rpc.Err {
	// fmt.Printf("start shardgrp DeleteShard\n")
	// defer fmt.Printf("done shardgrp DeleteShard\n")

	// Your code
	deleteargs := shardrpc.DeleteShardArgs{Shard: s, Num: num}
	i := 0
	length := len(ck.servers)
	maybe := false
	for {
		deletereply := shardrpc.DeleteShardReply{}

		ok := ck.clnt.Call(ck.servers[i], "KVServer.DeleteShard", &deleteargs, &deletereply)
		if ok && deletereply.Err == rpc.OK {
			return deletereply.Err
		} else if ok && deletereply.Err == rpc.ErrWrongGroup {
			return rpc.ErrWrongGroup
		} else if ok && deletereply.Err == rpc.ErrWrongLeader {
			i = (i + 1) % length
			if i == 0 {
				if maybe == false {
					return rpc.ErrWrongGroup
				} else {
					return rpc.ErrMaybe
				}
			}
		} else if !ok {
			maybe = true

			i = (i + 1) % length
			if i == 0 {
				return rpc.ErrMaybe
			}
		}
	}
}
