package shardkv

import (
	"fmt"
	"testing"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardctrler"
	"6.5840/shardkv1/shardgrp"
)

type configSequence struct {
	configs []*shardcfg.ShardConfig
	reads   int
}

func (seq *configSequence) Get(string) (string, rpc.Tversion, rpc.Err) {
	i := seq.reads
	seq.reads++
	if i >= len(seq.configs) {
		i = len(seq.configs) - 1
	}
	if seq.configs[i] == nil {
		return "", 0, rpc.ErrNoKey
	}
	return seq.configs[i].String(), rpc.Tversion(i + 1), rpc.OK
}

func (seq *configSequence) Put(string, string, rpc.Tversion) rpc.Err {
	panic("routing should not write configurations")
}

func TestClientRefreshRouting5A(t *testing.T) {
	ts := MakeTest(t, "Test (5A): refresh client routing ...", true)
	defer ts.Cleanup()
	gid := ts.setupKVService()
	other := gid + 1
	ts.Config.MakeGroupStart("shardgrp1d", []string{"--max-raft-state=-1"}, other, 3)
	direct := shardgrp.MakeClerk(ts.Config.MakeClient(), ts.Group(gid).SrvNames())

	for _, method := range []string{"Get", "Put"} {
		t.Run(method, func(t *testing.T) {
			key := "route-" + method
			if method == "Get" {
				if err := direct.Put(key, "value", 0); err != rpc.OK {
					t.Fatalf("setup Put returned %v", err)
				}
			}
			empty := shardcfg.MakeShardConfig()
			empty.Num = 1
			noServers := empty.Copy()
			noServers.Num = 2
			noServers.Groups[gid] = nil
			for sh := range noServers.Shards {
				noServers.Shards[sh] = gid
			}
			wrong := noServers.Copy()
			wrong.Num = 3
			wrong.Groups[gid] = ts.Group(gid).SrvNames()
			wrong.Groups[other] = ts.Group(other).SrvNames()
			for sh := range wrong.Shards {
				wrong.Shards[sh] = other
			}
			current := wrong.Copy()
			current.Num = 4
			current.Shards[shardcfg.Key2Shard(key)] = gid
			seq := &configSequence{configs: []*shardcfg.ShardConfig{nil, empty, noServers, wrong, current}}
			controller := &shardctrler.ShardCtrler{IKVClerk: seq}
			ck := MakeClerk(ts.Config.MakeClient(), controller).(*Clerk)
			if method == "Put" {
				for attempts := 0; ; attempts++ {
					err := ck.Put(key, "value", 0)
					if err == rpc.OK {
						break
					}
					if err != rpc.ErrMaybe || attempts >= 5 {
						t.Fatalf("routed Put returned %v", err)
					}
				}
			}
			if value, version, err := ck.Get(key); value != "value" || version != 1 || err != rpc.OK {
				t.Fatalf("routed Get returned %q, %d, %v", value, version, err)
			}
			if _, ok := ck.GetClerk(other); !ok {
				t.Fatal("client did not try the stale group")
			}
			cached, ok := ck.GetClerk(gid)
			if !ok {
				t.Fatal("client did not cache the current group")
			}
			reads := seq.reads
			if err := ck.Put(key, "stale", 0); err != rpc.ErrVersion {
				t.Fatalf("stale routed Put returned %v", err)
			}
			if err := ck.Put(key, "updated", 1); err != rpc.OK {
				t.Fatalf("routed update returned %v", err)
			}
			if value, version, err := ck.Get(key); value != "updated" || version != 2 || err != rpc.OK {
				t.Fatalf("updated Get returned %q, %d, %v", value, version, err)
			}
			if again, _ := ck.GetClerk(gid); again != cached || seq.reads != reads {
				t.Fatal("client did not reuse its configuration and group clerk")
			}
		})
	}
}

func TestClientConcurrentRouting5A(t *testing.T) {
	ts := MakeTest(t, "Test (5A): shared routing clerk ...", true)
	defer ts.Cleanup()
	ts.setupKVService()
	ck := MakeClerk(ts.Config.MakeClient(), ts.ShardCtrler())
	const clients = 8
	done := make(chan error, clients)
	for i := 0; i < clients; i++ {
		go func(i int) {
			key := fmt.Sprintf("concurrent-%d", i)
			if err := ck.Put(key, key, 0); err != rpc.OK {
				done <- fmt.Errorf("Put(%q) returned %v", key, err)
				return
			}
			value, version, err := ck.Get(key)
			if value != key || version != 1 || err != rpc.OK {
				done <- fmt.Errorf("Get(%q) returned %q, %d, %v", key, value, version, err)
				return
			}
			done <- nil
		}(i)
	}
	for i := 0; i < clients; i++ {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
}
