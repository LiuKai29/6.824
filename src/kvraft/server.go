package kvraft

import (
	"bytes"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"6.824/labgob"
	"6.824/labrpc"
	"6.824/raft"
)

const Debug = true

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf(format, a...)
	}
	return
}

type Op struct {
	// Your definitions here.
	// Field names must start with capital letters,
	// otherwise RPC will break.

	OpType   string // "Get", "Put", "Append"
	Key      string
	Value    string
	ClientId int64
	SeqId    int
}

type OpResult struct {
	ClientId int64
	SeqId    int
	Value    string
	Err      Err
}

type KVServer struct {
	mu      sync.Mutex
	me      int
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg
	dead    int32 // set by Kill()

	maxraftstate int // snapshot if log grows this big

	// Your definitions here.
	db          map[string]string
	lastSeq     map[int64]int
	waitChs     map[int]chan OpResult
	persister   *raft.Persister
	lastApplied int
}

func (kv *KVServer) submitOp(op Op) OpResult {
	index, _, isLeader := kv.rf.Start(op)
	if !isLeader {
		return OpResult{Err: ErrWrongLeader}
	}

	kv.mu.Lock()
	ch := make(chan OpResult, 1)
	if kv.waitChs != nil {
		kv.waitChs[index] = ch
	}
	kv.mu.Unlock()

	defer func() {
		kv.mu.Lock()
		delete(kv.waitChs, index)
		kv.mu.Unlock()
	}()

	select {
	case res := <-ch:
		// 防止旧 Leader 提交失败后，相同 index 被新 Leader 的其他命令覆盖
		if res.ClientId != op.ClientId || res.SeqId != op.SeqId {
			return OpResult{Err: ErrWrongLeader}
		}
		return res
	case <-time.After(500 * time.Millisecond):
		return OpResult{Err: ErrWrongLeader}
	}
}

func (kv *KVServer) Get(args *GetArgs, reply *GetReply) {
	// Your code here.
	op := Op{
		OpType:   "Get",
		Key:      args.Key,
		ClientId: args.ClientId,
		SeqId:    args.SeqId,
	}
	res := kv.submitOp(op)
	reply.Err = res.Err
	reply.Value = res.Value

}

func (kv *KVServer) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
	// Your code here.
	op := Op{
		OpType:   args.Op,
		Key:      args.Key,
		Value:    args.Value,
		ClientId: args.ClientId,
		SeqId:    args.SeqId,
	}
	res := kv.submitOp(op)
	reply.Err = res.Err
}

// the tester calls Kill() when a KVServer instance won't
// be needed again. for your convenience, we supply
// code to set rf.dead (without needing a lock),
// and a killed() method to test rf.dead in
// long-running loops. you can also add your own
// code to Kill(). you're not required to do anything
// about this, but it may be convenient (for example)
// to suppress debug output from a Kill()ed instance.
func (kv *KVServer) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
	kv.rf.Kill()
	// Your code here, if desired.
}

func (kv *KVServer) killed() bool {
	z := atomic.LoadInt32(&kv.dead)
	return z == 1
}

func (kv *KVServer) applier(applyCh chan raft.ApplyMsg) {
	for !kv.killed() {
		msg := <-applyCh
		// 处理 Snapshot 情况
		if msg.SnapshotValid {
			kv.mu.Lock()
			kv.lastApplied = msg.SnapshotIndex
			if kv.rf.CondInstallSnapshot(msg.SnapshotTerm, msg.SnapshotIndex, msg.Snapshot) {
				r := bytes.NewBuffer(msg.Snapshot)
				d := labgob.NewDecoder(r)
				d.Decode(&kv.db)
				d.Decode(&kv.lastSeq)
			}
			kv.mu.Unlock()
			continue
		}

		if !msg.CommandValid {
			continue
		}

		op := msg.Command.(Op)
		kv.mu.Lock()

		res := OpResult{
			ClientId: op.ClientId,
			SeqId:    op.SeqId,
			Err:      OK,
		}

		if op.OpType == "Get" {
			if val, ok := kv.db[op.Key]; ok {
				res.Value = val
			} else {
				res.Err = ErrNoKey
			}
		} else if op.SeqId > kv.lastSeq[op.ClientId] {
			// 防止过时的 Put / Append 请求被重复执行
			switch op.OpType {
			case "Put":
				kv.db[op.Key] = op.Value
			case "Append":
				kv.db[op.Key] += op.Value
			}
			kv.lastSeq[op.ClientId] = op.SeqId
		}

		kv.lastApplied = msg.CommandIndex
		if ch, ok := kv.waitChs[msg.CommandIndex]; ok {
			ch <- res
		}
		kv.mu.Unlock()
	}
}

// maxraftstate 与 persister.RaftStateSize() 的单位进行比较
// 靠近时需使用 rf.Snapshot() 进行快照
// maxraftstate == -1 时不需要快照
func (kv *KVServer) checkSnapshot() {
	for !kv.killed() {
		kv.mu.Lock()
		if kv.persister.RaftStateSize() > kv.maxraftstate {
			// 进行快照
			w := new(bytes.Buffer)
			e := labgob.NewEncoder(w)
			e.Encode(kv.db)
			e.Encode(kv.lastSeq)
			data := w.Bytes()
			kv.rf.Snapshot(kv.lastApplied, data)
		}
		kv.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	}
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant key/value service.
// me is the index of the current server in servers[].
// the k/v server should store snapshots through the underlying Raft
// implementation, which should call persister.SaveStateAndSnapshot() to
// atomically save the Raft state along with the snapshot.
// the k/v server should snapshot when Raft's saved state exceeds maxraftstate bytes,
// in order to allow Raft to garbage-collect its log. if maxraftstate is -1,
// you don't need to snapshot.
// StartKVServer() must return quickly, so it should start goroutines
// for any long-running work.
func StartKVServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister, maxraftstate int) *KVServer {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(Op{})

	kv := new(KVServer)
	kv.me = me
	kv.maxraftstate = maxraftstate

	// You may need initialization code here.

	kv.applyCh = make(chan raft.ApplyMsg)
	kv.rf = raft.Make(servers, me, persister, kv.applyCh)
	kv.db = make(map[string]string)
	kv.lastSeq = make(map[int64]int)
	kv.waitChs = make(map[int]chan OpResult)
	kv.persister = persister
	kv.lastApplied = 0

	// You may need initialization code here.
	go kv.applier(kv.applyCh)

	if kv.maxraftstate != -1 {
		go kv.checkSnapshot()
	}

	return kv
}
