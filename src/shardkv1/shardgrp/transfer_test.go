package shardgrp

import (
	"testing"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
)

func TestShardTransferFencing(t *testing.T) {
	key := "moving"
	id := shardcfg.Key2Shard(key)
	source := &KVServer{}
	for sh := range source.shards {
		source.shards[sh] = shard{Owned: true, Num: 1, Data: make(map[string]entry)}
	}
	dest := &KVServer{}
	checkGet := func(kv *KVServer, value string, version rpc.Tversion, err rpc.Err) {
		t.Helper()
		want := rpc.GetReply{Value: value, Version: version, Err: err}
		if got := kv.DoOp(rpc.GetArgs{Key: key}).(rpc.GetReply); got != want {
			t.Fatalf("Get returned %+v, want %+v", got, want)
		}
	}
	checkPut := func(kv *KVServer, value string, version rpc.Tversion, err rpc.Err) {
		t.Helper()
		if got := kv.DoOp(rpc.PutArgs{Key: key, Value: value, Version: version}).(rpc.PutReply); got.Err != err {
			t.Fatalf("Put returned %v, want %v", got.Err, err)
		}
	}
	checkPut(source, "first", 0, rpc.OK)
	checkPut(source, "second", 1, rpc.OK)
	freeze := shardrpc.FreezeShardArgs{Shard: id, Num: 2}
	frozen := source.DoOp(freeze).(shardrpc.FreezeShardReply)
	if frozen.Err != rpc.OK || frozen.Num != 2 || len(frozen.State) == 0 {
		t.Fatalf("FreezeShard returned %+v", frozen)
	}
	checkGet(source, "", 0, rpc.ErrWrongGroup)
	checkPut(source, "blocked", 2, rpc.ErrWrongGroup)
	other := "other"
	for shardcfg.Key2Shard(other) == id {
		other += "x"
	}
	if got := source.DoOp(rpc.PutArgs{Key: other, Value: "available"}).(rpc.PutReply); got.Err != rpc.OK {
		t.Fatalf("unaffected shard rejected Put: %v", got.Err)
	}
	restarted := &KVServer{}
	restarted.Restore(source.Snapshot())
	source = restarted
	checkPut(source, "blocked after restart", 2, rpc.ErrWrongGroup)
	if again := source.DoOp(freeze).(shardrpc.FreezeShardReply); again.Err != rpc.OK || again.Num != 2 {
		t.Fatalf("repeated freeze after restart returned %+v", again)
	}
	install := shardrpc.InstallShardArgs{Shard: id, Num: 2, State: frozen.State}
	if got := dest.DoOp(install).(shardrpc.InstallShardReply); got.Err != rpc.OK {
		t.Fatalf("InstallShard returned %v", got.Err)
	}
	checkGet(dest, "second", 2, rpc.OK)
	checkPut(dest, "third", 2, rpc.OK)
	if got := dest.DoOp(install).(shardrpc.InstallShardReply); got.Err != rpc.OK {
		t.Fatalf("duplicate install returned %v", got.Err)
	}
	checkGet(dest, "third", 3, rpc.OK)
	if got := dest.DoOp(shardrpc.DeleteShardArgs{Shard: id, Num: 2}).(shardrpc.DeleteShardReply); got.Err != rpc.ErrWrongGroup {
		t.Fatalf("delete of a serving shard returned %v", got.Err)
	}
	for i := 0; i < 2; i++ {
		if got := source.DoOp(shardrpc.DeleteShardArgs{Shard: id, Num: 2}).(shardrpc.DeleteShardReply); got.Err != rpc.OK {
			t.Fatalf("DeleteShard returned %v", got.Err)
		}
	}
	if source.shards[id].Data != nil {
		t.Fatal("deleted shard still holds data")
	}
	restarted = &KVServer{}
	restarted.Restore(source.Snapshot())
	source = restarted
	if got := source.DoOp(install).(shardrpc.InstallShardReply); got.Err != rpc.ErrVersion {
		t.Fatalf("old install resurrected a deleted shard: %v", got.Err)
	}
	if got := source.DoOp(freeze).(shardrpc.FreezeShardReply); got.Err != rpc.ErrNoKey || len(got.State) != 0 {
		t.Fatalf("freeze of deleted shard returned %+v", got)
	}
	back := dest.DoOp(shardrpc.FreezeShardArgs{Shard: id, Num: 3}).(shardrpc.FreezeShardReply)
	if back.Err != rpc.OK {
		t.Fatalf("return freeze failed: %v", back.Err)
	}
	if got := source.DoOp(shardrpc.InstallShardArgs{Shard: id, Num: 3, State: back.State}).(shardrpc.InstallShardReply); got.Err != rpc.OK {
		t.Fatalf("return install failed: %v", got.Err)
	}
	if got := source.DoOp(freeze).(shardrpc.FreezeShardReply); got.Err != rpc.ErrVersion {
		t.Fatalf("stale freeze returned %v", got.Err)
	}
	if got := source.DoOp(install).(shardrpc.InstallShardReply); got.Err != rpc.ErrVersion {
		t.Fatalf("stale install returned %v", got.Err)
	}
	if got := source.DoOp(shardrpc.DeleteShardArgs{Shard: id, Num: 2}).(shardrpc.DeleteShardReply); got.Err != rpc.ErrVersion {
		t.Fatalf("stale delete returned %v", got.Err)
	}
	checkGet(source, "third", 3, rpc.OK)
}

func TestTransferEmptyShard(t *testing.T) {
	id := shardcfg.Key2Shard("new")
	source := &KVServer{}
	source.shards[id] = shard{Owned: true, Num: 1, Data: make(map[string]entry)}
	frozen := source.DoOp(shardrpc.FreezeShardArgs{Shard: id, Num: 2}).(shardrpc.FreezeShardReply)
	dest := &KVServer{}
	if got := dest.DoOp(shardrpc.InstallShardArgs{Shard: id, Num: 2, State: frozen.State}).(shardrpc.InstallShardReply); got.Err != rpc.OK {
		t.Fatalf("empty install returned %v", got.Err)
	}
	if got := dest.DoOp(rpc.PutArgs{Key: "new", Value: "value"}).(rpc.PutReply); got.Err != rpc.OK {
		t.Fatalf("Put to transferred empty shard returned %v", got.Err)
	}
}
