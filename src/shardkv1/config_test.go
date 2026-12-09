package shardkv

import (
	"testing"

	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardctrler"
	"6.5840/tester1"
)

func TestConfigStorage5A(t *testing.T) {
	ts := MakeTest(t, "Test (5A): configuration storage ...", true)
	defer ts.Cleanup()

	writer := shardctrler.MakeShardCtrler(ts.Config.MakeClient())
	reader := shardctrler.MakeShardCtrler(ts.Config.MakeClient())
	if cfg := reader.Query(); cfg != nil {
		t.Fatalf("expected no configuration before initialization, got %v", cfg)
	}

	cfg := shardcfg.MakeShardConfig()
	cfg.JoinBalance(map[tester.Tgid][]string{shardcfg.Gid1: {"server1", "server2", "server3"}})
	expected := cfg.String()
	writer.InitConfig(cfg)
	cfg.Groups[shardcfg.Gid1][0] = "changed"

	first := reader.Query()
	if first == nil || first.String() != expected {
		t.Fatalf("another controller read %v, expected %s", first, expected)
	}
	first.Shards[0] = 0
	first.Groups[shardcfg.Gid1][0] = "changed again"
	reader.InitConfig(cfg)

	restarted := shardctrler.MakeShardCtrler(ts.Config.MakeClient())
	if got := restarted.Query(); got == nil || got.String() != expected {
		t.Fatalf("stored configuration changed: got %v, expected %s", got, expected)
	}
}
