package shardctrler

//
// Shardctrler with InitConfig, Query, and ChangeConfigTo methods
//

import (
	"6.5840/kvsrv1"
	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp"
	"6.5840/tester1"
)

const configKey = "shard-config"
const nextConfigKey = "shard-next-config"

// ShardCtrler for the controller and kv clerk.
type ShardCtrler struct {
	clnt *tester.Clnt
	kvtest.IKVClerk

	killed int32 // set by Kill()

	// Your data here.
}

// Make a ShardCltler, which stores its state in a kvsrv.
func MakeShardCtrler(clnt *tester.Clnt) *ShardCtrler {
	sck := &ShardCtrler{clnt: clnt}
	srv := tester.ServerName(tester.GRP0, 0)
	sck.IKVClerk = kvsrv.MakeClerk(clnt, srv)
	// Your code here.
	return sck
}

// The tester calls InitController() before starting a new
// controller. In part A, this method doesn't need to do anything. In
// B and C, this method implements recovery.
func (sck *ShardCtrler) InitController() {
	value, version, err := sck.Get(configKey)
	if err != rpc.OK {
		return
	}
	next, _, err := sck.Get(nextConfigKey)
	if err != rpc.OK {
		return
	}
	sck.finishConfig(shardcfg.FromString(value), shardcfg.FromString(next), version)
}

// Called once by the tester to supply the first configuration.  You
// can marshal ShardConfig into a string using shardcfg.String(), and
// then Put it in the kvsrv for the controller at version 0.  You can
// pick the key to name the configuration.  The initial configuration
// lists shardgrp shardcfg.Gid1 for all shards.
func (sck *ShardCtrler) InitConfig(cfg *shardcfg.ShardConfig) {
	sck.Put(configKey, cfg.String(), 0)
}

// Called by the tester to ask the controller to change the
// configuration from the current one to new.  While the controller
// changes the configuration it may be superseded by another
// controller.
func (sck *ShardCtrler) ChangeConfigTo(new *shardcfg.ShardConfig) {
	value, version, err := sck.Get(configKey)
	if err != rpc.OK || new == nil {
		return
	}
	current := shardcfg.FromString(value)
	if new.Num != current.Num+1 {
		return
	}
	for sh, from := range current.Shards {
		to := new.Shards[sh]
		if from != to && (len(current.Groups[from]) == 0 || len(new.Groups[to]) == 0) {
			return
		}
	}
	next, nextVersion, err := sck.Get(nextConfigKey)
	if err == rpc.OK {
		pending := shardcfg.FromString(next)
		if pending.Num > current.Num {
			sck.finishConfig(current, pending, version)
			return
		}
	} else if err != rpc.ErrNoKey {
		return
	}
	encoded := new.String()
	err = sck.Put(nextConfigKey, encoded, nextVersion)
	if err == rpc.ErrMaybe {
		next, _, err = sck.Get(nextConfigKey)
		if err != rpc.OK || next != encoded {
			return
		}
	} else if err != rpc.OK {
		return
	}
	sck.finishConfig(current, new, version)
}

func (sck *ShardCtrler) finishConfig(current, new *shardcfg.ShardConfig, version rpc.Tversion) {
	if new.Num != current.Num+1 {
		return
	}
	clerks := make(map[tester.Tgid]*shardgrp.Clerk)
	for sh, from := range current.Shards {
		to := new.Shards[sh]
		if from == to {
			continue
		}
		if len(current.Groups[from]) == 0 || len(new.Groups[to]) == 0 {
			return
		}
		if clerks[from] == nil {
			clerks[from] = shardgrp.MakeClerk(sck.clnt, current.Groups[from])
		}
		if clerks[to] == nil {
			clerks[to] = shardgrp.MakeClerk(sck.clnt, new.Groups[to])
		}
	}
	for sh, from := range current.Shards {
		to := new.Shards[sh]
		if from == to {
			continue
		}
		id := shardcfg.Tshid(sh)
		state, err := clerks[from].FreezeShard(id, new.Num)
		if err == rpc.ErrNoKey {
			continue
		}
		if err != rpc.OK {
			return
		}
		if err := clerks[to].InstallShard(id, state, new.Num); err != rpc.OK {
			return
		}
		if err := clerks[from].DeleteShard(id, new.Num); err != rpc.OK {
			return
		}
	}
	sck.Put(configKey, new.String(), version)
}

// Return the current configuration
func (sck *ShardCtrler) Query() *shardcfg.ShardConfig {
	value, _, err := sck.Get(configKey)
	if err != rpc.OK {
		return nil
	}
	return shardcfg.FromString(value)
}
