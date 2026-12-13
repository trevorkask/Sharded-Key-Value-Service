package shardgrp

import (
	"bytes"
	"sync"

	"6.5840/kvraft1/rsm"
	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
	"6.5840/tester1"
)

const (
	ENVKEY = "65840ENV"
)

type entry struct {
	Value   string
	Version rpc.Tversion
}

type shard struct {
	Owned  bool
	Frozen bool
	Num    shardcfg.Tnum
	Data   map[string]entry
}

type KVServer struct {
	mu  sync.Mutex
	me  int
	rsm *rsm.RSM
	gid tester.Tgid

	shards [shardcfg.NShards]shard
}

func (kv *KVServer) DoOp(req any) any {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	switch args := req.(type) {
	case rpc.GetArgs:
		sh := &kv.shards[shardcfg.Key2Shard(args.Key)]
		if !sh.Owned {
			return rpc.GetReply{Err: rpc.ErrWrongGroup}
		}
		item, ok := sh.Data[args.Key]
		if !ok {
			return rpc.GetReply{Err: rpc.ErrNoKey}
		}
		return rpc.GetReply{Value: item.Value, Version: item.Version, Err: rpc.OK}
	case rpc.PutArgs:
		sh := &kv.shards[shardcfg.Key2Shard(args.Key)]
		if !sh.Owned {
			return rpc.PutReply{Err: rpc.ErrWrongGroup}
		}
		item, ok := sh.Data[args.Key]
		if !ok && args.Version != 0 {
			return rpc.PutReply{Err: rpc.ErrNoKey}
		}
		if item.Version != args.Version {
			return rpc.PutReply{Err: rpc.ErrVersion}
		}
		sh.Data[args.Key] = entry{Value: args.Value, Version: args.Version + 1}
		return rpc.PutReply{Err: rpc.OK}
	case shardrpc.FreezeShardArgs:
		sh := &kv.shards[args.Shard]
		if args.Num < sh.Num || (args.Num == sh.Num && sh.Owned) {
			return shardrpc.FreezeShardReply{Num: sh.Num, Err: rpc.ErrVersion}
		}
		if !sh.Owned && !sh.Frozen {
			return shardrpc.FreezeShardReply{Num: sh.Num, Err: rpc.ErrNoKey}
		}
		sh.Owned = false
		sh.Frozen = true
		sh.Num = args.Num
		var buf bytes.Buffer
		if err := labgob.NewEncoder(&buf).Encode(sh.Data); err != nil {
			panic("cannot encode shard")
		}
		return shardrpc.FreezeShardReply{State: buf.Bytes(), Num: sh.Num, Err: rpc.OK}
	case shardrpc.InstallShardArgs:
		sh := &kv.shards[args.Shard]
		if args.Num < sh.Num {
			return shardrpc.InstallShardReply{Err: rpc.ErrVersion}
		}
		if args.Num == sh.Num {
			if sh.Owned {
				return shardrpc.InstallShardReply{Err: rpc.OK}
			}
			return shardrpc.InstallShardReply{Err: rpc.ErrVersion}
		}
		if sh.Owned {
			return shardrpc.InstallShardReply{Err: rpc.ErrWrongGroup}
		}
		var data map[string]entry
		if err := labgob.NewDecoder(bytes.NewReader(args.State)).Decode(&data); err != nil {
			panic("cannot decode shard")
		}
		if data == nil {
			data = make(map[string]entry)
		}
		*sh = shard{Owned: true, Num: args.Num, Data: data}
		return shardrpc.InstallShardReply{Err: rpc.OK}
	case shardrpc.DeleteShardArgs:
		sh := &kv.shards[args.Shard]
		if args.Num != sh.Num {
			return shardrpc.DeleteShardReply{Err: rpc.ErrVersion}
		}
		if sh.Owned {
			return shardrpc.DeleteShardReply{Err: rpc.ErrWrongGroup}
		}
		*sh = shard{Num: args.Num}
		return shardrpc.DeleteShardReply{Err: rpc.OK}
	default:
		panic("unsupported key/value operation")
	}
}

func (kv *KVServer) Snapshot() []byte {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	var buf bytes.Buffer
	if err := labgob.NewEncoder(&buf).Encode(kv.shards); err != nil {
		panic("cannot encode key/value snapshot")
	}
	return buf.Bytes()
}

func (kv *KVServer) Restore(data []byte) {
	if len(data) == 0 {
		return
	}
	var restored [shardcfg.NShards]shard
	if err := labgob.NewDecoder(bytes.NewReader(data)).Decode(&restored); err != nil {
		panic("cannot decode key/value snapshot")
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.shards = restored
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK {
		*reply = rpc.GetReply{Err: err}
		return
	}
	*reply = result.(rpc.GetReply)
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK {
		*reply = rpc.PutReply{Err: err}
		return
	}
	*reply = result.(rpc.PutReply)
}

// Freeze the specified shard (i.e., reject future Get/Puts for this
// shard) and return the key/values stored in that shard.
func (kv *KVServer) FreezeShard(args *shardrpc.FreezeShardArgs, reply *shardrpc.FreezeShardReply) {
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK {
		*reply = shardrpc.FreezeShardReply{Err: err}
		return
	}
	*reply = result.(shardrpc.FreezeShardReply)
}

// Install the supplied state for the specified shard.
func (kv *KVServer) InstallShard(args *shardrpc.InstallShardArgs, reply *shardrpc.InstallShardReply) {
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK {
		*reply = shardrpc.InstallShardReply{Err: err}
		return
	}
	*reply = result.(shardrpc.InstallShardReply)
}

// Delete the specified shard.
func (kv *KVServer) DeleteShard(args *shardrpc.DeleteShardArgs, reply *shardrpc.DeleteShardReply) {
	err, result := kv.rsm.Submit(*args)
	if err != rpc.OK {
		*reply = shardrpc.DeleteShardReply{Err: err}
		return
	}
	*reply = result.(shardrpc.DeleteShardReply)
}

// StartShardServerGrp starts a server for shardgrp `gid`.
//
// StartShardServerGrp() and MakeRSM() must return quickly, so they should
// start goroutines for any long-running work.
func StartServerShardGrp(servers []*labrpc.ClientEnd, gid tester.Tgid, me int, persister *tester.Persister, maxraftstate int) []any {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})
	labgob.Register(shardrpc.FreezeShardArgs{})
	labgob.Register(shardrpc.InstallShardArgs{})
	labgob.Register(shardrpc.DeleteShardArgs{})
	labgob.Register(rsm.Op{})

	kv := &KVServer{gid: gid, me: me}
	if gid == shardcfg.Gid1 {
		for sh := range kv.shards {
			kv.shards[sh] = shard{Owned: true, Num: shardcfg.NumFirst, Data: make(map[string]entry)}
		}
	}
	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)

	return []any{kv, kv.rsm.Raft()}
}

func NewServer(tc *tester.TesterClnt, ends []*labrpc.ClientEnd, grp tester.Tgid, srv int, persister *tester.Persister) []any {
	return StartServerShardGrp(ends, grp, srv, persister, tester.MaxRaftState)
}
