package shardkv

import (
	"fmt"
	"testing"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp"
	"6.5840/tester1"
)

func TestReconfigureSnapshotCatchup5A(t *testing.T) {
	for _, reliable := range []bool{true, false} {
		t.Run(fmt.Sprintf("reliable=%v", reliable), func(t *testing.T) {
			ts := MakeTestMaxRaft(t, "Test (5A): snapshot catchup after reconfiguration ...", reliable, false, 1)
			defer ts.Cleanup()
			first := ts.setupKVService()
			group := ts.Group(first)
			ck := ts.MakeClerk()
			keys, values := ts.SpreadPutsSize(ck, NKEYS, 256)
			source := shardgrp.MakeClerk(ts.Config.MakeClient(), group.SrvNames())
			if _, _, err := source.Get(keys[0]); err != rpc.OK {
				t.Fatalf("source Get returned %v", err)
			}
			leader := source.Leader()
			lagging, other := (leader+1)%3, (leader+2)%3
			group.ShutdownServer(lagging)
			second := ts.newGid()
			if !ts.joinGroups(ts.ShardCtrler(), []tester.Tgid{second}) {
				t.Fatal("join failed")
			}
			joined := ts.ShardCtrler().Query()
			if group.SnapshotSize() == 0 || ts.Group(second).SnapshotSize() == 0 {
				t.Fatal("reconfiguration did not produce snapshots")
			}
			moved := ""
			for _, key := range keys {
				if joined.Shards[shardcfg.Key2Shard(key)] == second {
					moved = key
					break
				}
			}
			if moved == "" {
				t.Fatal("join did not move any populated shard")
			}
			group.ShutdownServer(other)
			if err := group.StartServer(lagging); err != nil {
				t.Fatal(err)
			}
			group.ConnectAll()
			if _, _, err := source.Get(moved); err != rpc.ErrWrongGroup {
				t.Fatalf("source still serves a moved shard: %v", err)
			}
			group.ShutdownServer(leader)
			if err := group.StartServer(other); err != nil {
				t.Fatal(err)
			}
			group.ConnectAll()
			if _, _, err := source.Get(moved); err != rpc.ErrWrongGroup {
				t.Fatalf("new leader resurrected a moved shard: %v", err)
			}
			if source.Leader() != lagging {
				t.Fatal("the recovered follower did not become leader")
			}
			for i, key := range keys {
				ts.CheckGet(ck, key, values[i], 1)
				if err := ck.Put(key, values[i]+"-updated", 1); err != rpc.OK && err != rpc.ErrMaybe {
					t.Fatalf("Put after snapshot catchup returned %v", err)
				}
			}
			ts.leave(ts.ShardCtrler(), second)
			for _, gid := range []tester.Tgid{first, second} {
				servers := ts.Group(gid)
				servers.Shutdown()
				servers.StartServers()
			}
			for i, key := range keys {
				ts.CheckGet(ck, key, values[i]+"-updated", 2)
			}
		})
	}
}
