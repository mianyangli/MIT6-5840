package shardctrler

//
// Shardctrler with InitConfig, Query, and ChangeConfigTo methods
//

import (
	"encoding/json"
	"fmt"
	"log"
	"time"

	kvsrv "6.5840/kvsrv1"
	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp"
	tester "6.5840/tester1"
)

// CAS判断三个重要标记
type CtrlLease struct {
	Holder   string
	Epoch    uint64
	Deadline int64
}

// ShardCtrler for the controller and kv clerk.
type ShardCtrler struct {
	clnt *tester.Clnt
	kvtest.IKVClerk

	killed int32 // set by Kill()

	// Your data here.
	uuid string
}

const LeaseKey = "lease"
const LeaseTTL = 2 * time.Second

// 返回现在的时间
func nowMs() int64 {
	return time.Now().UnixMilli()
}

func encodeLease(l CtrlLease) string {
	b, err := json.Marshal(l)
	if err != nil {
		log.Fatalf("encodeLease err %v", err)
	}
	return string(b)
}
func decodeLease(s string) CtrlLease {
	var l CtrlLease
	if err := json.Unmarshal([]byte(s), &l); err != nil {
		log.Fatalf("decodeLease err %v", err)
	}
	return l
}

// Make a ShardCltler, which stores its state in a kvsrv.
func MakeShardCtrler(clnt *tester.Clnt) *ShardCtrler {
	sck := &ShardCtrler{clnt: clnt}
	sck.uuid = kvtest.RandValue(8)
	srv := tester.ServerName(tester.GRP0, 0)
	sck.IKVClerk = kvsrv.MakeClerk(clnt, srv)
	// Your code here.

	return sck
}

func (sck *ShardCtrler) acquireLease() (CtrlLease, bool) {
	srv := tester.ServerName(tester.GRP0, 0)
	kck := kvsrv.MakeClerk(sck.clnt, srv).(*kvsrv.Clerk)
	kck.Mode = kvsrv.ClerkLease

	for {

		// 1.获取当前时间
		now := nowMs()

		str, ver, err := kck.Get(LeaseKey)
		if err == rpc.ErrNoKey {
			// lease不存在， 首次创建
			nl := CtrlLease{
				Holder:   sck.uuid,
				Epoch:    1,
				Deadline: now + LeaseTTL.Milliseconds(),
			}
			putErr := kck.Put(LeaseKey, encodeLease(nl), 0)
			if putErr == rpc.OK {
				return nl, true
			}

			// Put失败， 存在其他线程并发创建
			continue
		}
		if err != rpc.OK {
			// 其他未知错误， 失败
			return CtrlLease{}, false
		}

		cur := decodeLease(str)

		// 2. 我自己已经持有了lease， 没有过过期
		if cur.Holder == sck.uuid && cur.Deadline > now {
			return cur, true
		}

		// 3. 别人持有， 但是还没有过期
		if cur.Holder != sck.uuid && cur.Deadline > now {
			return CtrlLease{}, false
		}

		// 4. lease已过期， 尝试抢占
		nl := CtrlLease{
			Holder:   sck.uuid,
			Epoch:    cur.Epoch + 1,
			Deadline: now + LeaseTTL.Milliseconds(),
		}
		putErr := kck.Put(LeaseKey, encodeLease(nl), ver)
		if putErr == rpc.OK {
			return nl, true
		}
	}
}

func (sck *ShardCtrler) renewLease(expect CtrlLease) (CtrlLease, bool) {
	srv := tester.ServerName(tester.GRP0, 0)
	kck := kvsrv.MakeClerk(sck.clnt, srv).(*kvsrv.Clerk)
	kck.Mode = kvsrv.ClerkLease

	now := nowMs()
	str, ver, err := kck.Get(LeaseKey)
	if err != rpc.OK {
		return CtrlLease{}, false
	}
	cur := decodeLease(str)

	if cur.Holder != expect.Holder ||
		cur.Epoch != expect.Epoch ||
		cur.Deadline != expect.Deadline ||
		cur.Deadline < now {
		return CtrlLease{}, false
	}

	nl := CtrlLease{
		Holder:   cur.Holder,
		Epoch:    cur.Epoch,
		Deadline: now + LeaseTTL.Milliseconds(),
	}

	putErr := kck.Put(LeaseKey, encodeLease(nl), ver)
	if putErr != rpc.OK {
		return CtrlLease{}, false
	}
	return nl, true
}

func (sck *ShardCtrler) checkLease(expect CtrlLease) bool {
	srv := tester.ServerName(tester.GRP0, 0)
	kck := kvsrv.MakeClerk(sck.clnt, srv).(*kvsrv.Clerk)
	kck.Mode = kvsrv.ClerkLease

	now := nowMs()
	str, _, err := kck.Get(LeaseKey)
	if err != rpc.OK {
		return false
	}
	cur := decodeLease(str)
	if cur.Holder != expect.Holder {
		return false
	}
	if cur.Epoch != expect.Epoch {
		return false
	}

	if cur.Deadline != expect.Deadline {
		return false
	}

	if cur.Deadline <= now {
		return false
	}
	return true
}

// The tester calls InitController() before starting a new
// controller. In part A, this method doesn't need to do anything. In
// B and C, this method implements recovery.
func (sck *ShardCtrler) InitController() {
	_, _, ok := sck.Get("config")
	if ok != rpc.OK {
		// 没有配置
		return
	}

	nextstr, _, ok := sck.Get("nextconfig")
	if ok != rpc.OK || nextstr == "" {
		// 没有中断的配置
		return
	}

	// 有中断的配置， 继续配置
	sck.ChangeConfigTo(shardcfg.FromString(nextstr))
}

// Called once by the tester to supply the first configuration.  You
// can marshal ShardConfig into a string using shardcfg.String(), and
// then Put it in the kvsrv for the controller at version 0.  You can
// pick the key to name the configuration.  The initial configuration
// lists shardgrp shardcfg.Gid1 for all shards.
func (sck *ShardCtrler) InitConfig(cfg *shardcfg.ShardConfig) {
	// Your code here
	str := cfg.String()
	nextkey := "nextconfig"
	key := "config"
	sck.Put(key, str, 0)
	sck.Put(nextkey, "", 0)
}

// Called by the tester to ask the controller to change the
// configuration from the current one to new.  While the controller
// changes the configuration it may be superseded by another
// controller.
func (sck *ShardCtrler) ChangeConfigTo(new *shardcfg.ShardConfig) {

	// lease, acLease := sck.acquireLease()
	// if acLease == false {
	// 	return
	// }

	old := sck.Query()
	casoldnum := old.Num

	for {
		str1, versionNext1, ok1 := sck.Get("nextconfig")
		if ok1 != rpc.OK && str1 != "" {
			log.Fatal("nextconfig not has the key")
			return
		}
		if str1 == "" {
			nextok := sck.Put("nextconfig", new.String(), versionNext1)
			if nextok != rpc.OK {
				// 出问题, 同时有多个controller去put了， 但是自己没成功。
				continue
			}
		} else {
			new = shardcfg.FromString(str1)
		}

		// 获得new， 即可退出
		break
	}

	casnewstring := new.String()

	for i, oldgid := range old.Shards {
		if old.Shards[i] == new.Shards[i] {
			continue
		}
		newgid := new.Shards[i]
		// 拿到分片所属的旧组， 并拿到集群
		oldServers := old.Groups[oldgid]
		newServers := new.Groups[newgid]

		// 拿到组的客户端
		srcCk := shardgrp.MakeClerk(sck.clnt, oldServers)
		shard := shardcfg.Tshid(i)
		var oldstate []byte
		var err rpc.Err
		// 找到old gid的servers， FreezeShard(s, new.Num)， 拿到State
		for {
			// if !sck.checkLease(lease) {
			// 	return
			// }

			// newlease, ok := sck.renewLease(lease)
			// if ok {
			// 	lease = newlease
			// } else {
			// 	return
			// }
			oldstate, err = srcCk.FreezeShard(shard, new.Num)
			if err == rpc.OK {
				break
			} else if err == rpc.ErrWrongGroup {
				break
			}
		}

		dstCk := shardgrp.MakeClerk(sck.clnt, newServers)
		for {
			// if !sck.checkLease(lease) {
			// 	return
			// }
			// newlease, ok := sck.renewLease(lease)
			// if ok {
			// 	lease = newlease
			// } else {
			// 	return
			// }

			err = dstCk.InstallShard(shard, oldstate, new.Num)

			if err == rpc.OK {
				break
			} else if err == rpc.ErrWrongGroup {
				break
			}
		}

		for {

			// if !sck.checkLease(lease) {
			// 	return
			// }

			// newlease, ok := sck.renewLease(lease)
			// if ok {
			// 	lease = newlease
			// } else {
			// 	return
			// }
			err = srcCk.DeleteShard(shard, new.Num)
			if err == rpc.OK {
				break
			} else if err == rpc.ErrWrongGroup {
				break
			}
		}

	}

	// fmt.Println("finish ConfigTo")

	// // 如果没被别的线程抢先， 这是约束， 防止线程问题
	// if !sck.checkLease(lease) {
	// 	return
	// }
	// newLease, renewok := sck.renewLease(lease)
	// if !renewok {
	// 	return
	// }
	// lease = newLease

	// CAS put config

	for {
		curoldstring, version, ok := sck.Get("config")
		if ok != rpc.OK {
			log.Fatal("delete config???????????????????????")
			return
		}

		curoldnum := shardcfg.FromString(curoldstring).Num

		// 只要当前的config没有配置成功， 那么就配置
		if curoldnum == casoldnum {
			err := sck.Put("config", new.String(), version)
			if err != rpc.OK {
				// 死循环：当前的config一直没移动完成， 一直put， put不进去
				fmt.Println("set config err")
				continue
			}
		}

		// 如果已经被配置过， 退出
		break
	}

	// if !sck.checkLease(lease) {
	// 	return
	// }
	// newLease, renewok = sck.renewLease(lease)
	// if !renewok {
	// 	return
	// }
	// lease = newLease
	for {
		curnewstring, versionNext2, ok2 := sck.Get("nextconfig")
		if ok2 != rpc.OK {
			log.Fatal("delete nextconfig???????????????????????")
			return
		}

		// 只有当当前的new 还是自己的new的时候，才可以put
		if curnewstring == casnewstring {
			errnext := sck.Put("nextconfig", "", versionNext2)

			// 死循环： 一直当前的new就是自己的new，
			if errnext != rpc.OK {
				fmt.Println("set nextconfig err")
				continue
			}
		}

		// 如果nextconfig已经被设置过， 那么就退出
		break
	}
	// fmt.Println("finish ConfigTo and Put in kvsrv")
}

// Return the current configuration
func (sck *ShardCtrler) Query() *shardcfg.ShardConfig {
	// Your code here.
	// fmt.Printf("start shardctler Query\n")
	// defer fmt.Printf("done shardctler Query\n")

	key := "config"
	var cfg *shardcfg.ShardConfig
	str, _, ok := sck.Get(key)
	if ok == rpc.OK {
		cfg = shardcfg.FromString(str)
		return cfg
	}
	return nil
}
