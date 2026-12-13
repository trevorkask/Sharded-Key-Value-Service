package shardkv

import (
	"fmt"
	"testing"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp"
	"6.5840/tester1"
)

func TestTransferRPC5A(t *testing.T) {
	for _, reliable := range []bool{true, false} {
		t.Run(fmt.Sprintf("reliable=%v", reliable), func(t *testing.T) {
			ts := MakeTestMaxRaft(t, "Test (5A): shard transfer RPCs ...", reliable, false, 1)
			defer ts.Cleanup()
			gid := ts.setupKVService()
			other := gid + 1
			ts.Config.MakeGroupStart("shardgrp1d", []string{"--max-raft-state=1"}, other, 3)
			source := shardgrp.MakeClerk(ts.Config.MakeClient(), ts.Group(gid).SrvNames())
			dest := shardgrp.MakeClerk(ts.Config.MakeClient(), ts.Group(other).SrvNames())
			key := "moving"
			id := shardcfg.Key2Shard(key)
			if err := source.Put(key, "before", 0); err != rpc.OK && err != rpc.ErrMaybe {
				t.Fatalf("initial Put returned %v", err)
			}
			state, err := source.FreezeShard(id, 2)
			if err != rpc.OK {
				t.Fatalf("FreezeShard returned %v", err)
			}
			ts.Group(gid).ShutdownServer(source.Leader())
			if _, err := source.FreezeShard(id, 2); err != rpc.OK {
				t.Fatalf("freeze after failover returned %v", err)
			}
			if _, _, err := source.Get(key); err != rpc.ErrWrongGroup {
				t.Fatalf("frozen source Get returned %v", err)
			}
			unaffected := "other"
			for shardcfg.Key2Shard(unaffected) == id {
				unaffected += "x"
			}
			if err := source.Put(unaffected, "available", 0); err != rpc.OK && err != rpc.ErrMaybe {
				t.Fatalf("unaffected shard Put returned %v", err)
			}
			if err := dest.InstallShard(id, state, 2); err != rpc.OK {
				t.Fatalf("InstallShard returned %v", err)
			}
			ts.Group(other).ShutdownServer(dest.Leader())
			if value, version, err := dest.Get(key); value != "before" || version != 1 || err != rpc.OK {
				t.Fatalf("destination after failover returned %q, %d, %v", value, version, err)
			}
			if err := dest.Put(key, "after", 1); err != rpc.OK && err != rpc.ErrMaybe {
				t.Fatalf("destination update returned %v", err)
			}
			if err := dest.InstallShard(id, state, 2); err != rpc.OK {
				t.Fatalf("duplicate install returned %v", err)
			}
			for i := 0; i < 2; i++ {
				if err := source.DeleteShard(id, 2); err != rpc.OK {
					t.Fatalf("DeleteShard returned %v", err)
				}
			}
			for _, groupID := range []tester.Tgid{gid, other} {
				servers := ts.Group(groupID)
				if servers.SnapshotSize() == 0 {
					t.Fatal("transfer did not produce a snapshot")
				}
				servers.Shutdown()
				servers.StartServers()
				servers.ConnectAll()
			}
			if value, version, err := dest.Get(key); value != "after" || version != 2 || err != rpc.OK {
				t.Fatalf("destination after restart returned %q, %d, %v", value, version, err)
			}
			if _, _, err := source.Get(key); err != rpc.ErrWrongGroup {
				t.Fatalf("deleted source after restart returned %v", err)
			}
			if err := source.InstallShard(id, state, 2); err != rpc.ErrVersion {
				t.Fatalf("old install after restart returned %v", err)
			}
			if value, version, err := source.Get(unaffected); value != "available" || version != 1 || err != rpc.OK {
				t.Fatalf("unaffected shard returned %q, %d, %v", value, version, err)
			}
		})
	}
}
