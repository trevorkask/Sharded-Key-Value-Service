package rsm

import (
	"bytes"
	"strconv"
	"testing"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/raftapi"
)

type snapshotCounter struct {
	value int
}

func (sm *snapshotCounter) DoOp(req any) any {
	sm.value += req.(int)
	return sm.value
}

func (sm *snapshotCounter) Snapshot() []byte {
	return []byte(strconv.Itoa(sm.value))
}

func (sm *snapshotCounter) Restore(data []byte) {
	value, err := strconv.Atoi(string(data))
	if err != nil {
		panic(err)
	}
	sm.value = value
}

type snapshotRaft struct {
	submissionRaft
	size  int
	saved chan raftapi.ApplyMsg
}

func (rf *snapshotRaft) PersistBytes() int {
	return rf.size
}

func (rf *snapshotRaft) Snapshot(index int, data []byte) {
	rf.saved <- raftapi.ApplyMsg{SnapshotValid: true, SnapshotIndex: index, Snapshot: data}
}

func makeSnapshotRSM(t *testing.T, limit, size int) (*RSM, *snapshotRaft) {
	t.Helper()
	rf := &snapshotRaft{
		submissionRaft: submissionRaft{started: make(chan raftapi.ApplyMsg, 8), term: 1, leader: true},
		size:           size,
		saved:          make(chan raftapi.ApplyMsg, 8),
	}
	rsm := &RSM{
		rf: rf, sm: &snapshotCounter{}, maxraftstate: limit,
		applyCh: make(chan raftapi.ApplyMsg, 8), pending: make(map[uint64]pendingRequest),
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		rsm.readApply()
	}()
	t.Cleanup(func() {
		close(rsm.applyCh)
		<-done
	})
	return rsm, rf
}

func submitSnapshotIncrement(t *testing.T, rsm *RSM, rf *snapshotRaft) (raftapi.ApplyMsg, chan SubmitReply) {
	t.Helper()
	done := make(chan SubmitReply, 1)
	go func() {
		err, rep := rsm.Submit(1)
		done <- SubmitReply{Err: err, Rep: rep}
	}()
	select {
	case msg := <-rf.started:
		return msg, done
	case <-time.After(time.Second):
		t.Fatal("increment did not reach Raft")
		return raftapi.ApplyMsg{}, done
	}
}

func awaitSnapshotResult(t *testing.T, done chan SubmitReply, want SubmitReply) {
	t.Helper()
	select {
	case got := <-done:
		if got != want {
			t.Fatalf("Submit returned %+v, want %+v", got, want)
		}
	case <-time.After(time.Second):
		t.Fatal("Submit did not return")
	}
}

func TestSnapshotThreshold(t *testing.T) {
	for _, test := range []struct {
		name  string
		limit int
		size  int
		want  bool
	}{
		{"disabled", -1, 200, false},
		{"below limit", 100, 99, false},
		{"at limit", 100, 100, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			rsm, rf := makeSnapshotRSM(t, test.limit, test.size)
			msg, done := submitSnapshotIncrement(t, rsm, rf)
			rsm.applyCh <- msg
			awaitSnapshotResult(t, done, SubmitReply{Err: rpc.OK, Rep: 1})
			select {
			case saved := <-rf.saved:
				if !test.want || saved.SnapshotIndex != msg.CommandIndex {
					t.Fatalf("unexpected snapshot at index %d", saved.SnapshotIndex)
				}
				restored := &RSM{sm: &snapshotCounter{}}
				restored.restoreSnapshot(saved.Snapshot)
				if restored.lastApplied != msg.CommandIndex || restored.sm.DoOp(1) != 2 {
					t.Fatal("snapshot did not preserve the state and applied index")
				}
			default:
				if test.want {
					t.Fatal("log reached its size limit without a snapshot")
				}
			}
		})
	}
}

func TestInstallSnapshotWhilePending(t *testing.T) {
	rsm, rf := makeSnapshotRSM(t, -1, 0)
	msg, done := submitSnapshotIncrement(t, rsm, rf)
	var buf bytes.Buffer
	if err := labgob.NewEncoder(&buf).Encode(snapshot{Index: msg.CommandIndex, State: []byte("10")}); err != nil {
		t.Fatal(err)
	}
	saved := raftapi.ApplyMsg{SnapshotValid: true, SnapshotIndex: msg.CommandIndex, Snapshot: buf.Bytes()}
	rsm.applyCh <- saved
	awaitSnapshotResult(t, done, SubmitReply{Err: rpc.ErrWrongLeader})
	rsm.applyCh <- msg
	for want := 11; want <= 12; want++ {
		msg, done = submitSnapshotIncrement(t, rsm, rf)
		rsm.applyCh <- msg
		awaitSnapshotResult(t, done, SubmitReply{Err: rpc.OK, Rep: want})
		rsm.applyCh <- saved
		rsm.applyCh <- msg
	}
}
