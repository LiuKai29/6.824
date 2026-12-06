package shardkv

import (
	"bytes"
	"sync"
	"sync/atomic"
	"time"

	"6.824/labgob"
	"6.824/labrpc"
	"6.824/raft"
	"6.824/shardctrler"
)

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

type ShardKV struct {
	mu           sync.Mutex
	me           int
	rf           *raft.Raft
	applyCh      chan raft.ApplyMsg
	make_end     func(string) *labrpc.ClientEnd
	gid          int
	ctrlers      []*labrpc.ClientEnd
	maxraftstate int // snapshot if log grows this big

	// Your definitions here.
	dead        int32 // set by Kill()
	mck         *shardctrler.Clerk
	db          map[string]string
	lastSeq     map[int64]int
	waitChs     map[int]chan OpResult
	persister   *raft.Persister
	lastApplied int
}

func (kv *ShardKV) submitOp(op Op) OpResult {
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

func (kv *ShardKV) Get(args *GetArgs, reply *GetReply) {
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

func (kv *ShardKV) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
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

// the tester calls Kill() when a ShardKV instance won't
// be needed again. you are not required to do anything
// in Kill(), but it might be convenient to (for example)
// turn off debug output from this instance.
func (kv *ShardKV) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
	kv.rf.Kill()
	// Your code here, if desired.
}

func (kv *ShardKV) killed() bool {
	z := atomic.LoadInt32(&kv.dead)
	return z == 1
}

func (kv *ShardKV) applier() {
	for !kv.killed() {
		msg := <-kv.applyCh
		// 处理 Snapshot 情况
		if msg.SnapshotValid {
			kv.mu.Lock()
			if kv.rf.CondInstallSnapshot(msg.SnapshotTerm, msg.SnapshotIndex, msg.Snapshot) {
				kv.lastApplied = msg.SnapshotIndex
				r := bytes.NewBuffer(msg.Snapshot)
				d := labgob.NewDecoder(r)
				var db map[string]string
				var lastSeq map[int64]int
				if d.Decode(&db) == nil && d.Decode(&lastSeq) == nil {
					kv.db = db
					kv.lastSeq = lastSeq
				}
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

// maxraftstate 与 persister.RaftStateSize() 进行比较
// 超过时使用 rf.Snapshot() 进行快照，maxraftstate == -1 时不需要快照
func (kv *ShardKV) checkSnapshot() {
	for !kv.killed() {
		kv.mu.Lock()
		if kv.maxraftstate != -1 && kv.lastApplied > 0 && kv.persister.RaftStateSize() > kv.maxraftstate {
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

// servers[] contains the ports of the servers in this group.
//
// me is the index of the current server in servers[].
//
// the k/v server should store snapshots through the underlying Raft
// implementation, which should call persister.SaveStateAndSnapshot() to
// atomically save the Raft state along with the snapshot.
//
// the k/v server should snapshot when Raft's saved state exceeds
// maxraftstate bytes, in order to allow Raft to garbage-collect its
// log. if maxraftstate is -1, you don't need to snapshot.
//
// gid is this group's GID, for interacting with the shardctrler.
//
// pass ctrlers[] to shardctrler.MakeClerk() so you can send
// RPCs to the shardctrler.
//
// make_end(servername) turns a server name from a
// Config.Groups[gid][i] into a labrpc.ClientEnd on which you can
// send RPCs. You'll need this to send RPCs to other groups.
//
// look at client.go for examples of how to use ctrlers[]
// and make_end() to send RPCs to the group owning a specific shard.
//
// StartServer() must return quickly, so it should start goroutines
// for any long-running work.
func StartServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister, maxraftstate int, gid int, ctrlers []*labrpc.ClientEnd, make_end func(string) *labrpc.ClientEnd) *ShardKV {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(Op{})

	kv := new(ShardKV)
	kv.me = me
	kv.maxraftstate = maxraftstate
	kv.make_end = make_end
	kv.gid = gid
	kv.ctrlers = ctrlers

	// Your initialization code here.
	kv.mck = shardctrler.MakeClerk(kv.ctrlers)
	kv.db = make(map[string]string)
	kv.lastSeq = make(map[int64]int)
	kv.waitChs = make(map[int]chan OpResult)
	kv.persister = persister
	kv.lastApplied = 0

	kv.applyCh = make(chan raft.ApplyMsg)
	kv.rf = raft.Make(servers, me, persister, kv.applyCh)

	go kv.applier()
	if kv.maxraftstate != -1 {
		go kv.checkSnapshot()
	}

	return kv
}
