package shardgrp

import (
	"testing"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
	"6.5840/tester1"
)

func dropReplyAndRestart(t *testing.T, ck *Clerk, group *tester.ServerGrp, method string, beforeRestart func()) func() {
	t.Helper()
	transport := ck.clnt
	lost := false
	ck.clnt = clerkRPC(func(server, name string, args, reply interface{}) bool {
		ok := transport.Call(server, name, args, reply)
		if !ok || lost || name != "KVServer."+method {
			return ok
		}
		var err rpc.Err
		switch r := reply.(type) {
		case *rpc.PutReply:
			err = r.Err
		case *shardrpc.FreezeShardReply:
			err = r.Err
		case *shardrpc.InstallShardReply:
			err = r.Err
		case *shardrpc.DeleteShardReply:
			err = r.Err
		}
		if err != rpc.OK {
			return ok
		}
		lost = true
		if beforeRestart != nil {
			beforeRestart()
		}
		if group.SnapshotSize() == 0 {
			t.Fatal("operation was acknowledged without a snapshot")
		}
		group.Shutdown()
		group.StartServers()
		return false
	})
	return func() {
		t.Helper()
		ck.clnt = transport
		if !lost {
			t.Fatalf("did not drop a successful %s reply", method)
		}
	}
}

func TestLostRepliesAcrossSnapshots5A(t *testing.T) {
	cfg := tester.MakeConfig(t, 1, true, "kvsrv1d", nil)
	defer cfg.Cleanup()
	first, second := shardcfg.Gid1, shardcfg.Gid1+1
	for _, gid := range []tester.Tgid{first, second} {
		cfg.MakeGroupStart("shardgrp1d", []string{"--max-raft-state=1"}, gid, 3)
	}
	source := MakeClerk(cfg.MakeClient(), cfg.Group(first).SrvNames())
	dest := MakeClerk(cfg.MakeClient(), cfg.Group(second).SrvNames())
	key := "moving"
	id := shardcfg.Key2Shard(key)
	checkValue := func(ck *Clerk, value string, version rpc.Tversion) {
		t.Helper()
		if got, ver, err := ck.Get(key); got != value || ver != version || err != rpc.OK {
			t.Fatalf("Get returned %q, %d, %v; want %q, %d, OK", got, ver, err, value, version)
		}
	}

	checkLoss := dropReplyAndRestart(t, source, cfg.Group(first), "Put", nil)
	if err := source.Put(key, "first", 0); err != rpc.ErrMaybe {
		t.Fatalf("lost Put reply returned %v, want ErrMaybe", err)
	}
	checkLoss()
	checkValue(source, "first", 1)

	checkLoss = dropReplyAndRestart(t, source, cfg.Group(first), "FreezeShard", nil)
	state, err := source.FreezeShard(id, 2)
	if err != rpc.OK {
		t.Fatalf("retried freeze returned %v", err)
	}
	checkLoss()
	if _, _, err := source.Get(key); err != rpc.ErrWrongGroup {
		t.Fatalf("frozen shard after restart returned %v", err)
	}
	if err := source.Put(key, "blocked", 1); err != rpc.ErrWrongGroup {
		t.Fatalf("frozen shard accepted Put after restart: %v", err)
	}

	checkLoss = dropReplyAndRestart(t, dest, cfg.Group(second), "InstallShard", func() {
		writer := MakeClerk(cfg.MakeClient(), cfg.Group(second).SrvNames())
		checkValue(writer, "first", 1)
		if err := writer.Put(key, "second", 1); err != rpc.OK {
			t.Fatalf("write before restart returned %v", err)
		}
	})
	if err := dest.InstallShard(id, state, 2); err != rpc.OK {
		t.Fatalf("retried install returned %v", err)
	}
	checkLoss()
	checkValue(dest, "second", 2)

	checkLoss = dropReplyAndRestart(t, source, cfg.Group(first), "DeleteShard", nil)
	if err := source.DeleteShard(id, 2); err != rpc.OK {
		t.Fatalf("retried delete returned %v", err)
	}
	checkLoss()
	if data, err := source.FreezeShard(id, 2); err != rpc.ErrNoKey || len(data) != 0 {
		t.Fatalf("deleted shard returned %d bytes and %v", len(data), err)
	}
	if err := source.InstallShard(id, state, 2); err != rpc.ErrVersion {
		t.Fatalf("old install after deletion returned %v", err)
	}
	checkValue(dest, "second", 2)
}
