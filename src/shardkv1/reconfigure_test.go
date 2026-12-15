package shardkv

import (
	"fmt"
	"testing"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/tester1"
)

func TestLeaveStaleClients5A(t *testing.T) {
	ts := MakeTest(t, "Test (5A): stale clients after leave ...", true)
	defer ts.Cleanup()
	first := ts.setupKVService()
	second := ts.newGid()
	sck := ts.ShardCtrler()
	if !ts.joinGroups(sck, []tester.Tgid{second}) {
		t.Fatal("join failed")
	}
	joined := sck.Query()
	key := ""
	for i := 0; ; i++ {
		key = fmt.Sprintf("leave-%d", i)
		if joined.Shards[shardcfg.Key2Shard(key)] == first {
			break
		}
	}
	reader := ts.MakeClerk()
	writer := ts.MakeClerk()
	if err := writer.Put(key, "before", 0); err != rpc.OK {
		t.Fatalf("initial Put returned %v", err)
	}
	ts.CheckGet(reader, key, "before", 1)
	ts.leave(sck, first)
	left := sck.Query()
	if left.Num != joined.Num+1 || left.IsMember(first) {
		t.Fatalf("leave published the wrong configuration: %v", left)
	}
	sck.ChangeConfigTo(joined)
	sck.ChangeConfigTo(left)
	if got := sck.Query(); got.String() != left.String() {
		t.Fatalf("replayed configuration changed the current one: %v", got)
	}
	ts.Group(first).Shutdown()
	if err := writer.Put(key, "after", 1); err != rpc.OK {
		t.Fatalf("stale client Put after shutdown returned %v", err)
	}
	ts.CheckGet(reader, key, "after", 2)
}
