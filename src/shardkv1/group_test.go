package shardkv

import (
	"fmt"
	"testing"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp"
)

func TestGroupReadWrite5A(t *testing.T) {
	ts := MakeTest(t, "Test (5A): replicated shard group ...", true)
	defer ts.Cleanup()
	gid := ts.setupKVService()
	group := ts.Group(gid)
	ck := shardgrp.MakeClerk(ts.Config.MakeClient(), group.SrvNames())

	if value, version, err := ck.Get("missing"); value != "" || version != 0 || err != rpc.ErrNoKey {
		t.Fatalf("missing Get returned %q, %d, %v", value, version, err)
	}
	if err := ck.Put("missing", "bad", 1); err != rpc.ErrNoKey {
		t.Fatalf("Put with a missing version returned %v", err)
	}

	keys := make(map[shardcfg.Tshid]string)
	for i := 0; len(keys) < shardcfg.NShards; i++ {
		key := fmt.Sprintf("key-%d", i)
		keys[shardcfg.Key2Shard(key)] = key
	}
	for _, key := range keys {
		if err := ck.Put(key, "first", 0); err != rpc.OK {
			t.Fatalf("initial Put(%q) returned %v", key, err)
		}
		if err := ck.Put(key, "stale", 0); err != rpc.ErrVersion {
			t.Fatalf("stale Put(%q) returned %v", key, err)
		}
		if err := ck.Put(key, "second", 1); err != rpc.OK {
			t.Fatalf("update Put(%q) returned %v", key, err)
		}
	}

	leader := ck.Leader()
	group.ShutdownServer(leader)
	for _, key := range keys {
		if value, version, err := ck.Get(key); value != "second" || version != 2 || err != rpc.OK {
			t.Fatalf("Get(%q) after failover returned %q, %d, %v", key, value, version, err)
		}
		if err := ck.Put(key, "third", 2); err != rpc.OK {
			t.Fatalf("Put(%q) after failover returned %v", key, err)
		}
	}
	if ck.Leader() == leader {
		t.Fatal("clerk did not switch away from the stopped leader")
	}
	group.Shutdown()
	group.StartServers()
	group.ConnectAll()
	for _, key := range keys {
		if value, version, err := ck.Get(key); value != "third" || version != 3 || err != rpc.OK {
			t.Fatalf("Get(%q) after restart returned %q, %d, %v", key, value, version, err)
		}
	}
}

func TestGroupRejectsUnownedShards5A(t *testing.T) {
	ts := MakeTest(t, "Test (5A): unowned shards ...", true)
	defer ts.Cleanup()
	gid := shardcfg.Gid1 + 1
	ts.Config.MakeGroupStart("shardgrp1d", []string{"--max-raft-state=-1"}, gid, 3)
	ck := shardgrp.MakeClerk(ts.Config.MakeClient(), ts.Group(gid).SrvNames())
	if value, version, err := ck.Get("key"); value != "" || version != 0 || err != rpc.ErrWrongGroup {
		t.Fatalf("unowned Get returned %q, %d, %v", value, version, err)
	}
	if err := ck.Put("key", "value", 0); err != rpc.ErrWrongGroup {
		t.Fatalf("unowned Put returned %v", err)
	}
}
