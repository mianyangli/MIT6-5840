package lock

import (
	"log"

	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
)

type LockState int

const (
	LockIota LockState = iota
	LockRead
	LockWrite
)

type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	ck kvtest.IKVClerk
	// You may add code here
	// lock name -> key
	lname string

	// lock Object UUID
	luuid string
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// Use l as the key to store the "lock state" (you would have to decide
// precisely what the lock state is).
func MakeLock(ck kvtest.IKVClerk, l string) *Lock {
	lk := &Lock{ck: ck}
	lk.lname = l
	lk.luuid = kvtest.RandValue(8)
	return lk
}

func (lk *Lock) Acquire() {

	for {

		value, ver, err := lk.ck.Get(lk.lname)

		//获得了version， 就看两样东西
		//如果已经存在了这个key value， 就检查这个value的值是不是当前UUID；检查ver是否相等
		if err == rpc.OK {
			//如果UUID相等 && 可以ver相等， 那么就可以获取到这把锁。否则陷入循环。
			if value == lk.luuid || value == "" {
				equ_uuid_err := lk.ck.Put(lk.lname, lk.luuid, ver)
				if equ_uuid_err == rpc.OK {
					break
				} else if equ_uuid_err == rpc.ErrMaybe {
					maybe_value, _, maybe_err := lk.ck.Get(lk.lname)
					if maybe_err == rpc.OK && maybe_value == lk.luuid {
						break
					}
				}
			}

			//如果没存在， 并且成功加入进去了， 那么就可以退出， 发生写倾斜，重新找
		} else if err == rpc.ErrNoKey {
			nokey_err := lk.ck.Put(lk.lname, lk.luuid, 0)
			if nokey_err == rpc.OK {
				break
			}
		}
	}
}

func (lk *Lock) Release() {
	//释放就是， 此时已经确定自己拿到了这把锁， 也就是这把锁的UUID是自己， 那么就要把
	//这个UUID变成一个空
	value, ver, err := lk.ck.Get(lk.lname)
	if err != rpc.OK {
		log.Fatal("the lock is not exist?")
	}

	if value != lk.luuid {
		log.Fatal("get not the lock, but release it is?")
	}

	exist_matchuuid_err := lk.ck.Put(lk.lname, "", ver)
	if exist_matchuuid_err == rpc.ErrMaybe {
		maybe_value, _, maybe_err := lk.ck.Get(lk.lname)
		if maybe_err == rpc.OK && maybe_value == lk.luuid {
			log.Fatal("not finish Put value ' ' ")
		}
	}
	if exist_matchuuid_err == rpc.ErrVersion {
		log.Fatal("may be other client has the same uuid or both get lock")
	}
}
