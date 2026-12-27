package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.

type FileData struct {
	Name string
	Data []byte
}

type WorkerFinishArg struct {
	WorkerId int
	WorkType WorkType
	Files    []FileData
}

type WorkType int

const (
	Waiting WorkType = iota
	MapWork
	ReduceWork
)

type FileReply struct {
	Files    []FileData
	WorkerId int
	WorkType WorkType
	NReduce  int
}

const coordinatorAddress = "127.0.0.1:1234"
