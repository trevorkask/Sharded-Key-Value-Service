package kvraft

import (
	"strconv"
	"sync"
	"testing"

	"6.5840/kvsrv1/rpc"
)

func TestSnapshotRoundTrip(t *testing.T) {
	kv := &KVServer{data: make(map[string]entry)}
	for _, args := range []rpc.PutArgs{
		{Key: "k", Value: "first"},
		{Key: "k", Value: "second", Version: 1},
		{Key: "", Value: "empty key"},
		{Key: "empty", Value: ""},
	} {
		if reply := kv.DoOp(args).(rpc.PutReply); reply.Err != rpc.OK {
			t.Fatalf("Put(%+v) returned %v", args, reply.Err)
		}
	}
	snapshot := kv.Snapshot()
	if len(snapshot) == 0 {
		t.Fatal("snapshot is empty")
	}
	kv.DoOp(rpc.PutArgs{Key: "k", Value: "later", Version: 2})

	restored := &KVServer{data: map[string]entry{"stale": {Value: "old", Version: 10}}}
	for i := 0; i < 2; i++ {
		restored.Restore(snapshot)
		for _, check := range []struct {
			key  string
			want rpc.GetReply
		}{
			{"k", rpc.GetReply{Value: "second", Version: 2, Err: rpc.OK}},
			{"", rpc.GetReply{Value: "empty key", Version: 1, Err: rpc.OK}},
			{"empty", rpc.GetReply{Version: 1, Err: rpc.OK}},
			{"stale", rpc.GetReply{Err: rpc.ErrNoKey}},
			{"missing", rpc.GetReply{Err: rpc.ErrNoKey}},
		} {
			if reply := restored.DoOp(rpc.GetArgs{Key: check.key}).(rpc.GetReply); reply != check.want {
				t.Fatalf("restored Get(%q) returned %+v, want %+v", check.key, reply, check.want)
			}
		}
		if reply := restored.DoOp(rpc.PutArgs{Key: "k", Value: "second", Version: 1}).(rpc.PutReply); reply.Err != rpc.ErrVersion {
			t.Fatalf("replayed Put returned %v", reply.Err)
		}
		if reply := restored.DoOp(rpc.PutArgs{Key: "k", Value: "third", Version: 2}).(rpc.PutReply); reply.Err != rpc.OK {
			t.Fatalf("new Put returned %v", reply.Err)
		}
		if reply := restored.DoOp(rpc.GetArgs{Key: "k"}).(rpc.GetReply); reply != (rpc.GetReply{Value: "third", Version: 3, Err: rpc.OK}) {
			t.Fatalf("Get after new Put returned %+v", reply)
		}
	}
	if reply := kv.DoOp(rpc.GetArgs{Key: "k"}).(rpc.GetReply); reply != (rpc.GetReply{Value: "later", Version: 3, Err: rpc.OK}) {
		t.Fatalf("restoring changed the original server: %+v", reply)
	}
}

func TestSnapshotEmptyState(t *testing.T) {
	empty := &KVServer{data: make(map[string]entry)}
	kv := &KVServer{data: map[string]entry{"stale": {Value: "old", Version: 1}}}
	kv.Restore(empty.Snapshot())
	if reply := kv.DoOp(rpc.GetArgs{Key: "stale"}).(rpc.GetReply); reply.Err != rpc.ErrNoKey {
		t.Fatalf("empty snapshot left a stale key: %+v", reply)
	}
	kv.Restore(nil)
	if reply := kv.DoOp(rpc.PutArgs{Key: "new", Value: "value"}).(rpc.PutReply); reply.Err != rpc.OK {
		t.Fatalf("Put after empty snapshot returned %v", reply.Err)
	}
}

func TestSnapshotRejectsInvalidData(t *testing.T) {
	kv := &KVServer{data: map[string]entry{"k": {Value: "saved", Version: 4}}}
	snapshot := kv.Snapshot()
	for _, data := range [][]byte{[]byte("invalid snapshot"), snapshot[:len(snapshot)/2]} {
		func() {
			defer func() {
				if recover() == nil {
					t.Error("Restore accepted an invalid snapshot")
				}
			}()
			kv.Restore(data)
		}()
		if reply := kv.DoOp(rpc.GetArgs{Key: "k"}).(rpc.GetReply); reply != (rpc.GetReply{Value: "saved", Version: 4, Err: rpc.OK}) {
			t.Fatalf("invalid snapshot changed the state: %+v", reply)
		}
	}
}

func TestSnapshotDuringWrites(t *testing.T) {
	kv := &KVServer{data: make(map[string]entry)}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			args := rpc.PutArgs{Key: "k", Value: strconv.Itoa(i + 1), Version: rpc.Tversion(i)}
			if reply := kv.DoOp(args).(rpc.PutReply); reply.Err != rpc.OK {
				t.Errorf("Put(%+v) returned %v", args, reply.Err)
			}
		}
	}()
	defer wg.Wait()
	for i := 0; i < 200; i++ {
		restored := &KVServer{}
		restored.Restore(kv.Snapshot())
		reply := restored.DoOp(rpc.GetArgs{Key: "k"}).(rpc.GetReply)
		if reply.Err == rpc.ErrNoKey && reply.Version == 0 && reply.Value == "" {
			continue
		}
		if reply.Err != rpc.OK || reply.Value != strconv.FormatUint(uint64(reply.Version), 10) || reply.Version == 0 || reply.Version > 200 {
			t.Fatalf("snapshot mixed values and versions: %+v", reply)
		}
	}
}
