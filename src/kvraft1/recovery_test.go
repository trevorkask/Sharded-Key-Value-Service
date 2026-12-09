package kvraft

import (
	"testing"

	"6.5840/kvsrv1/rpc"
	"6.5840/tester1"
)

func TestLostPutReplyAfterRestart4B(t *testing.T) {
	cfg := tester.MakeConfig(t, 3, true, "kvraft1d", []string{"--max-raft-state=-1"})
	defer cfg.Cleanup()
	group := cfg.Group(Gid)
	ck := MakeClerk(cfg.MakeClient(), group.SrvNames()).(*Clerk)
	if value, version, err := ck.Get("k"); value != "" || version != 0 || err != rpc.ErrNoKey {
		t.Fatalf("initial Get returned %q, %d, %v", value, version, err)
	}
	leader := ck.Leader()
	clnt := ck.clnt
	lost := false
	ck.clnt = clerkRPC(func(server, method string, args, reply interface{}) bool {
		ok := clnt.Call(server, method, args, reply)
		if !lost && ok && method == "KVServer.Put" && reply.(*rpc.PutReply).Err == rpc.OK {
			if server != group.SrvName(leader) {
				t.Fatalf("Put went to %s, expected leader %s", server, group.SrvName(leader))
			}
			lost = true
			group.ShutdownServer(leader)
			return false
		}
		return ok
	})
	if err := ck.Put("k", "first", 0); err != rpc.ErrMaybe {
		t.Fatalf("Put after losing the reply returned %v, want ErrMaybe", err)
	}
	if !lost || ck.Leader() == leader {
		t.Fatalf("did not recover from the lost reply: lost=%v, leader=%d", lost, ck.Leader())
	}
	ck.clnt = clnt
	if value, version, err := ck.Get("k"); value != "first" || version != 1 || err != rpc.OK {
		t.Fatalf("Get after retry returned %q, %d, %v", value, version, err)
	}

	if err := group.StartServer(leader); err != nil {
		t.Fatalf("restart leader: %v", err)
	}
	group.ConnectAll()
	if err := ck.Put("k", "second", 1); err != rpc.OK {
		t.Fatalf("Put after restarting the leader returned %v", err)
	}

	group.Shutdown()
	group.StartServers()
	ck = MakeClerk(cfg.MakeClient(), group.SrvNames()).(*Clerk)
	if value, version, err := ck.Get("k"); value != "second" || version != 2 || err != rpc.OK {
		t.Fatalf("Get after restarting all servers returned %q, %d, %v", value, version, err)
	}
	for _, args := range []rpc.PutArgs{
		{Key: "k", Value: "first", Version: 0},
		{Key: "k", Value: "second", Version: 1},
	} {
		if err := ck.Put(args.Key, args.Value, args.Version); err != rpc.ErrVersion {
			t.Fatalf("replayed Put(%+v) returned %v, want ErrVersion", args, err)
		}
	}
	if value, version, err := ck.Get("k"); value != "second" || version != 2 || err != rpc.OK {
		t.Fatalf("replayed writes changed the value: %q, %d, %v", value, version, err)
	}
	if err := ck.Put("k", "third", 2); err != rpc.OK {
		t.Fatalf("new Put after recovery returned %v", err)
	}
	if value, version, err := ck.Get("k"); value != "third" || version != 3 || err != rpc.OK {
		t.Fatalf("Get after new write returned %q, %d, %v", value, version, err)
	}
}
