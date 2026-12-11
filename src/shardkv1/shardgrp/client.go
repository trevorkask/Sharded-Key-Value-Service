package shardgrp

import (
	"sync"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/tester1"
)

type rpcClient interface {
	Call(string, string, interface{}, interface{}) bool
}

type Clerk struct {
	mu      sync.Mutex
	clnt    rpcClient
	servers []string
	leader  int
}

func MakeClerk(clnt *tester.Clnt, servers []string) *Clerk {
	ck := &Clerk{clnt: clnt, servers: servers}
	return ck
}

func (ck *Clerk) Leader() int {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	return ck.leader
}

func (ck *Clerk) rememberLeader(server int) {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	ck.leader = server
}

func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	args := rpc.GetArgs{Key: key}
	server := ck.Leader()
	for attempts := 1; ; attempts++ {
		var reply rpc.GetReply
		if ck.clnt.Call(ck.servers[server], "KVServer.Get", &args, &reply) &&
			(reply.Err == rpc.OK || reply.Err == rpc.ErrNoKey || reply.Err == rpc.ErrWrongGroup) {
			ck.rememberLeader(server)
			return reply.Value, reply.Version, reply.Err
		}
		server = (server + 1) % len(ck.servers)
		if attempts%len(ck.servers) == 0 {
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	args := rpc.PutArgs{Key: key, Value: value, Version: version}
	server := ck.Leader()
	retried := false
	for attempts := 1; ; attempts++ {
		var reply rpc.PutReply
		if ck.clnt.Call(ck.servers[server], "KVServer.Put", &args, &reply) {
			switch reply.Err {
			case rpc.OK, rpc.ErrNoKey, rpc.ErrVersion, rpc.ErrWrongGroup:
				ck.rememberLeader(server)
				if retried && (reply.Err == rpc.ErrVersion || reply.Err == rpc.ErrWrongGroup) {
					return rpc.ErrMaybe
				}
				return reply.Err
			}
		}
		retried = true
		server = (server + 1) % len(ck.servers)
		if attempts%len(ck.servers) == 0 {
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func (ck *Clerk) FreezeShard(s shardcfg.Tshid, num shardcfg.Tnum) ([]byte, rpc.Err) {
	// Your code here
	return nil, ""
}

func (ck *Clerk) InstallShard(s shardcfg.Tshid, state []byte, num shardcfg.Tnum) rpc.Err {
	// Your code here
	return ""
}

func (ck *Clerk) DeleteShard(s shardcfg.Tshid, num shardcfg.Tnum) rpc.Err {
	// Your code here
	return ""
}
