package shardgrp

import (
	"fmt"
	"testing"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
)

func TestSnapshotKeepsShardOwnership(t *testing.T) {
	keys := make(map[shardcfg.Tshid]string)
	for i := 0; len(keys) < shardcfg.NShards; i++ {
		key := fmt.Sprintf("key-%d", i)
		keys[shardcfg.Key2Shard(key)] = key
	}
	kv := &KVServer{}
	for sh := range kv.shards {
		if sh%2 == 0 {
			kv.shards[sh] = shard{Owned: true, Data: make(map[string]entry)}
		}
	}
	key := keys[0]
	for version := rpc.Tversion(0); version < 2; version++ {
		if reply := kv.DoOp(rpc.PutArgs{Key: key, Value: "saved", Version: version}).(rpc.PutReply); reply.Err != rpc.OK {
			t.Fatalf("Put returned %v", reply.Err)
		}
	}
	saved := kv.Snapshot()
	kv.DoOp(rpc.PutArgs{Key: key, Value: "later", Version: 2})
	restored := &KVServer{}
	restored.Restore(saved)
	for sh, key := range keys {
		want := rpc.GetReply{Err: rpc.ErrWrongGroup}
		if sh%2 == 0 {
			want.Err = rpc.ErrNoKey
		}
		if sh == 0 {
			want = rpc.GetReply{Value: "saved", Version: 2, Err: rpc.OK}
		}
		if got := restored.DoOp(rpc.GetArgs{Key: key}).(rpc.GetReply); got != want {
			t.Fatalf("restored shard %d returned %+v, want %+v", sh, got, want)
		}
	}
	if reply := restored.DoOp(rpc.PutArgs{Key: key, Value: "stale", Version: 1}).(rpc.PutReply); reply.Err != rpc.ErrVersion {
		t.Fatalf("stale Put after restore returned %v", reply.Err)
	}
	if reply := restored.DoOp(rpc.PutArgs{Key: keys[2], Value: "new"}).(rpc.PutReply); reply.Err != rpc.OK {
		t.Fatalf("Put to restored empty shard returned %v", reply.Err)
	}
}
