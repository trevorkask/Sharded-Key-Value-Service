package shardkv

//
// client code to talk to a sharded key/value service.
//
// the client uses the shardctrler to query for the current
// configuration and find the assignment of shards (keys) to groups,
// and then talks to the group that holds the key's shard.
//

import (
	"sync"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardctrler"
	"6.5840/shardkv1/shardgrp"
	"6.5840/tester1"
)

type Clerk struct {
	mu   sync.Mutex
	clnt *tester.Clnt
	sck  *shardctrler.ShardCtrler
	rcks map[tester.Tgid]*shardgrp.Clerk
	cfg  *shardcfg.ShardConfig
}

// The tester calls MakeClerk and passes in a shardctrler so that
// client can call it's Query method
func MakeClerk(clnt *tester.Clnt, sck *shardctrler.ShardCtrler) kvtest.IKVClerk {
	ck := &Clerk{
		clnt: clnt,
		sck:  sck,
	}
	ck.rcks = make(map[tester.Tgid]*shardgrp.Clerk)
	ck.cfg = sck.Query()
	return ck
}

func (ck *Clerk) GetClerk(gid tester.Tgid) (*shardgrp.Clerk, bool) {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	rck, ok := ck.rcks[gid]
	return rck, ok
}

func (ck *Clerk) clerkForKey(key string) *shardgrp.Clerk {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	if ck.cfg == nil {
		return nil
	}
	gid, servers, ok := ck.cfg.GidServers(shardcfg.Key2Shard(key))
	if !ok || len(servers) == 0 {
		return nil
	}
	if ck.rcks[gid] == nil {
		ck.rcks[gid] = shardgrp.MakeClerk(ck.clnt, servers)
	}
	return ck.rcks[gid]
}

func (ck *Clerk) refreshConfig() {
	time.Sleep(20 * time.Millisecond)
	cfg := ck.sck.Query()
	ck.mu.Lock()
	defer ck.mu.Unlock()
	if cfg != nil && (ck.cfg == nil || cfg.Num > ck.cfg.Num) {
		ck.cfg = cfg
	}
}

// Get a key from a shardgrp.  You can use shardcfg.Key2Shard(key) to
// find the shard responsible for the key and ck.sck.Query() to read
// the current configuration and lookup the servers in the group
// responsible for key.  You can make a clerk for that group by
// calling shardgrp.MakeClerk(ck.clnt, servers).
func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	for {
		if rck := ck.clerkForKey(key); rck != nil {
			value, version, err := rck.TryGet(key)
			if err != rpc.ErrWrongGroup && err != rpc.ErrWrongLeader {
				return value, version, err
			}
		}
		ck.refreshConfig()
	}
}

// Put a key to a shard group.
func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	retried := false
	for {
		if rck := ck.clerkForKey(key); rck != nil {
			err := rck.TryPut(key, value, version)
			if err == rpc.ErrWrongLeader {
				retried = true
			} else if err != rpc.ErrWrongGroup {
				if retried && err == rpc.ErrVersion {
					return rpc.ErrMaybe
				}
				return err
			}
		}
		ck.refreshConfig()
	}
}
