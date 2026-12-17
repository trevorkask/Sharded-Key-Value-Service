package shardctrler

import (
	"fmt"
	"testing"

	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp"
	"6.5840/tester1"
)

type interruptedStore struct {
	kvtest.IKVClerk
	afterPut func(string, rpc.Err) rpc.Err
}

func (store *interruptedStore) Put(key, value string, version rpc.Tversion) rpc.Err {
	err := store.IKVClerk.Put(key, value, version)
	return store.afterPut(key, err)
}

func TestRecoverTransferStages5B(t *testing.T) {
	for stage := 0; stage <= 3; stage++ {
		t.Run([]string{"recorded", "frozen", "installed", "deleted"}[stage], func(t *testing.T) {
			cfg := tester.MakeConfig(t, 1, true, "kvsrv1d", nil)
			defer cfg.Cleanup()
			first, second := shardcfg.Gid1, shardcfg.Gid1+1
			for _, gid := range []tester.Tgid{first, second} {
				cfg.MakeGroupStart("shardgrp1d", []string{"--max-raft-state=1"}, gid, 3)
			}
			controller := MakeShardCtrler(cfg.MakeClient())
			initial := shardcfg.MakeShardConfig()
			initial.JoinBalance(map[tester.Tgid][]string{first: cfg.Group(first).SrvNames()})
			controller.InitConfig(initial)
			source := shardgrp.MakeClerk(cfg.MakeClient(), cfg.Group(first).SrvNames())
			dest := shardgrp.MakeClerk(cfg.MakeClient(), cfg.Group(second).SrvNames())
			keys := make(map[shardcfg.Tshid]string)
			for i := 0; len(keys) < shardcfg.NShards; i++ {
				key := fmt.Sprintf("key-%d", i)
				keys[shardcfg.Key2Shard(key)] = key
			}
			for _, key := range keys {
				if err := source.Put(key, key, 0); err != rpc.OK {
					t.Fatalf("initial Put returned %v", err)
				}
			}
			next := initial.Copy()
			next.JoinBalance(map[tester.Tgid][]string{second: cfg.Group(second).SrvNames()})
			controller.IKVClerk = &interruptedStore{controller.IKVClerk, func(key string, err rpc.Err) rpc.Err {
				if key == nextConfigKey && err == rpc.OK {
					panic("controller stopped")
				}
				return err
			}}
			func() {
				defer func() {
					if got := recover(); got != "controller stopped" {
						t.Fatalf("expected a stop after recording the change, got %v", got)
					}
				}()
				controller.ChangeConfigTo(next)
			}()
			if got := controller.Query(); got.String() != initial.String() {
				t.Fatal("configuration was published before moving shards")
			}
			var moving shardcfg.Tshid
			for sh, gid := range next.Shards {
				if gid == second {
					moving = shardcfg.Tshid(sh)
					break
				}
			}
			if stage >= 1 {
				state, err := source.FreezeShard(moving, next.Num)
				if err != rpc.OK {
					t.Fatalf("freeze returned %v", err)
				}
				if stage >= 2 {
					if err := dest.InstallShard(moving, state, next.Num); err != rpc.OK {
						t.Fatalf("install returned %v", err)
					}
					if err := dest.Put(keys[moving], "updated", 1); err != rpc.OK {
						t.Fatalf("write after install returned %v", err)
					}
				}
				if stage >= 3 {
					if err := source.DeleteShard(moving, next.Num); err != rpc.OK {
						t.Fatalf("delete returned %v", err)
					}
				}
			}
			for _, gid := range []tester.Tgid{first, second} {
				cfg.Group(gid).Shutdown()
				cfg.Group(gid).StartServers()
			}
			replacement := MakeShardCtrler(cfg.MakeClient())
			replacement.InitController()
			replacement.InitController()
			if got := replacement.Query(); got.String() != next.String() {
				t.Fatalf("recovery published %v, want %v", got, next)
			}
			for sh, key := range keys {
				ck := source
				if next.Shards[sh] == second {
					ck = dest
					if _, _, err := source.Get(key); err != rpc.ErrWrongGroup {
						t.Fatalf("old group still serves shard %d: %v", sh, err)
					}
				}
				want, version := key, rpc.Tversion(1)
				if sh == moving && stage >= 2 {
					want, version = "updated", 2
				}
				if value, ver, err := ck.Get(key); value != want || ver != version || err != rpc.OK {
					t.Fatalf("recovered Get(%q) returned %q, %d, %v", key, value, ver, err)
				}
			}
		})
	}
}

func TestLostConfigWriteReplies5B(t *testing.T) {
	cfg := tester.MakeConfig(t, 1, true, "kvsrv1d", nil)
	defer cfg.Cleanup()
	controller := MakeShardCtrler(cfg.MakeClient())
	initial := shardcfg.MakeShardConfig()
	initial.JoinBalance(map[tester.Tgid][]string{shardcfg.Gid1: {"unused"}})
	controller.InitConfig(initial)
	lost := make(map[string]int)
	controller.IKVClerk = &interruptedStore{controller.IKVClerk, func(key string, err rpc.Err) rpc.Err {
		if err == rpc.OK {
			lost[key]++
			return rpc.ErrMaybe
		}
		return err
	}}
	next := initial.Copy()
	next.Num++
	controller.ChangeConfigTo(next)
	if lost[nextConfigKey] != 1 || lost[configKey] != 1 {
		t.Fatalf("did not lose both configuration write replies: %v", lost)
	}
	replacement := MakeShardCtrler(cfg.MakeClient())
	replacement.InitController()
	if got := replacement.Query(); got.String() != next.String() {
		t.Fatalf("lost reply changed the committed configuration: %v", got)
	}
}
