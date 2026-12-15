package shardgrp

import (
	"reflect"
	"testing"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardgrp/shardrpc"
)

type clerkRPC func(string, string, interface{}, interface{}) bool

func (call clerkRPC) Call(server, method string, args, reply interface{}) bool {
	return call(server, method, args, reply)
}

func TestClerkReturnsAfterOneRound(t *testing.T) {
	for _, method := range []string{"Get", "Put"} {
		t.Run(method, func(t *testing.T) {
			ck := &Clerk{servers: []string{"a", "b", "c"}, leader: 1}
			calls := 0
			ck.clnt = clerkRPC(func(server, name string, args, reply interface{}) bool {
				if calls >= len(ck.servers) || server != ck.servers[(calls+1)%len(ck.servers)] || name != "KVServer."+method {
					t.Fatalf("unexpected RPC: %s %s", server, name)
				}
				calls++
				return false
			})
			var err rpc.Err
			if method == "Get" {
				_, _, err = ck.TryGet("key")
			} else {
				err = ck.TryPut("key", "value", 1)
			}
			if err != rpc.ErrWrongLeader || calls != len(ck.servers) {
				t.Fatalf("returned %v after %d calls", err, calls)
			}
		})
	}
}

func TestTransferClerkRetries(t *testing.T) {
	for _, method := range []string{"FreezeShard", "InstallShard", "DeleteShard"} {
		t.Run(method, func(t *testing.T) {
			ck := &Clerk{servers: []string{"a", "b", "c"}}
			calls := 0
			var first any
			ck.clnt = clerkRPC(func(server, name string, args, reply interface{}) bool {
				if calls >= 4 || name != "KVServer."+method || server != ck.servers[min(calls, 2)] {
					t.Fatalf("unexpected transfer RPC: %s %s", server, name)
				}
				if calls == 0 {
					first = args
				} else if !reflect.DeepEqual(first, args) {
					t.Fatal("retry changed the transfer arguments")
				}
				calls++
				if calls == 1 {
					return false
				}
				err := rpc.Err(rpc.OK)
				if calls == 2 {
					err = rpc.ErrWrongLeader
				} else if calls == 4 {
					err = rpc.ErrVersion
				}
				switch r := reply.(type) {
				case *shardrpc.FreezeShardReply:
					*r = shardrpc.FreezeShardReply{State: []byte("state"), Num: 2, Err: err}
				case *shardrpc.InstallShardReply:
					r.Err = err
				case *shardrpc.DeleteShardReply:
					r.Err = err
				}
				return true
			})
			for _, want := range []rpc.Err{rpc.OK, rpc.ErrVersion} {
				var err rpc.Err
				switch method {
				case "FreezeShard":
					var state []byte
					state, err = ck.FreezeShard(1, 2)
					if err == rpc.OK && string(state) != "state" {
						t.Fatalf("freeze returned %q", state)
					}
				case "InstallShard":
					err = ck.InstallShard(1, []byte("state"), 2)
				case "DeleteShard":
					err = ck.DeleteShard(1, 2)
				}
				if err != want || ck.Leader() != 2 {
					t.Fatalf("transfer returned %v with leader %d, want %v", err, ck.Leader(), want)
				}
			}
			if calls != 4 {
				t.Fatalf("made %d calls, want 4", calls)
			}
		})
	}
}

func TestClerkGetRetries(t *testing.T) {
	servers := []string{"a", "b", "c"}
	wantServers := []string{"a", "b", "c", "c"}
	calls := 0
	ck := &Clerk{servers: servers}
	ck.clnt = clerkRPC(func(server, method string, args, reply interface{}) bool {
		if calls >= len(wantServers) {
			t.Fatal("Get made an unexpected extra RPC")
		}
		if server != wantServers[calls] || method != "KVServer.Get" || *args.(*rpc.GetArgs) != (rpc.GetArgs{Key: "k"}) {
			t.Fatalf("unexpected RPC %d: %s %s %+v", calls, server, method, args)
		}
		calls++
		switch calls {
		case 1:
			return false
		case 2:
			*reply.(*rpc.GetReply) = rpc.GetReply{Err: rpc.ErrWrongLeader}
		case 3:
			*reply.(*rpc.GetReply) = rpc.GetReply{Value: "value", Version: 7, Err: rpc.OK}
		case 4:
			*reply.(*rpc.GetReply) = rpc.GetReply{Err: rpc.ErrNoKey}
		}
		return true
	})
	if value, version, err := ck.Get("k"); value != "value" || version != 7 || err != rpc.OK {
		t.Fatalf("Get returned %q, %d, %v", value, version, err)
	}
	if ck.Leader() != 2 {
		t.Fatalf("cached leader is %d, want 2", ck.Leader())
	}
	if value, version, err := ck.Get("k"); value != "" || version != 0 || err != rpc.ErrNoKey {
		t.Fatalf("missing Get returned %q, %d, %v", value, version, err)
	}
	if calls != len(wantServers) {
		t.Fatalf("made %d RPCs, want %d", calls, len(wantServers))
	}
}

func TestClerkPutRetries(t *testing.T) {
	for _, test := range []struct {
		name    string
		replies []rpc.Err
		want    rpc.Err
	}{
		{"success", []rpc.Err{rpc.OK}, rpc.OK},
		{"missing", []rpc.Err{rpc.ErrNoKey}, rpc.ErrNoKey},
		{"wrong group", []rpc.Err{rpc.ErrWrongGroup}, rpc.ErrWrongGroup},
		{"version conflict", []rpc.Err{rpc.ErrVersion}, rpc.ErrVersion},
		{"find leader", []rpc.Err{rpc.ErrWrongLeader, rpc.OK}, rpc.OK},
		{"lost reply", []rpc.Err{"", rpc.ErrVersion}, rpc.ErrMaybe},
		{"lost reply before move", []rpc.Err{"", rpc.ErrWrongGroup}, rpc.ErrMaybe},
		{"leadership change before move", []rpc.Err{rpc.ErrWrongLeader, rpc.ErrWrongGroup}, rpc.ErrMaybe},
		{"leadership change", []rpc.Err{rpc.ErrWrongLeader, rpc.ErrVersion}, rpc.ErrMaybe},
		{"lost request", []rpc.Err{"", rpc.OK}, rpc.OK},
		{"full round", []rpc.Err{"", rpc.ErrWrongLeader, "", rpc.OK}, rpc.OK},
	} {
		t.Run(test.name, func(t *testing.T) {
			ck := &Clerk{servers: []string{"a", "b", "c"}}
			calls := 0
			ck.clnt = clerkRPC(func(server, method string, args, reply interface{}) bool {
				if calls >= len(test.replies) {
					t.Fatal("Put made an unexpected extra RPC")
				}
				if server != ck.servers[calls%len(ck.servers)] || method != "KVServer.Put" ||
					*args.(*rpc.PutArgs) != (rpc.PutArgs{Key: "k", Value: "value", Version: 3}) {
					t.Fatalf("unexpected RPC %d: %s %s %+v", calls, server, method, args)
				}
				err := test.replies[calls]
				calls++
				if err == "" {
					return false
				}
				*reply.(*rpc.PutReply) = rpc.PutReply{Err: err}
				return true
			})
			if err := ck.Put("k", "value", 3); err != test.want {
				t.Fatalf("Put returned %v, want %v", err, test.want)
			}
			if calls != len(test.replies) || ck.Leader() != (calls-1)%len(ck.servers) {
				t.Fatalf("made %d RPCs and cached leader %d", calls, ck.Leader())
			}
			server := ck.servers[ck.Leader()]
			ck.clnt = clerkRPC(func(to, method string, args, reply interface{}) bool {
				if to != server {
					t.Fatalf("next Put went to %s, want cached leader %s", to, server)
				}
				*reply.(*rpc.PutReply) = rpc.PutReply{Err: rpc.ErrVersion}
				return true
			})
			if err := ck.Put("k", "value", 3); err != rpc.ErrVersion {
				t.Fatalf("next Put returned %v, want ErrVersion", err)
			}
		})
	}
}
