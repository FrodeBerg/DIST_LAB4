package mr

import (
	"encoding/gob"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type WorkerState int

const (
	StateWaiting WorkerState = iota
	StateRunning
	StateDone
)

type WorkerObject struct {
	State       WorkerState
	TimeStamp   time.Time
	Progress    float64
	Speculative bool
}

type CoordinatorState struct {
	Files      []string
	MapWorkers []WorkerObject
	RedWorkers []WorkerObject
	MapOutputs [][]FileData
}

type Coordinator struct {
	mu         sync.Mutex
	files      []string
	mapWorkers []WorkerObject
	redWorkers []WorkerObject
	mapOutputs [][]FileData
}

const TIMEOUT_DELAY = 10 * time.Second
const ALLOWED_WORKER_DIFF = 0.25 // 25% skillnad innan en speculative körs igång

func (c *Coordinator) loadState() error {
	file, err := os.Open("coordinator-state.gob")
	if err != nil {
		return err
	}
	defer file.Close()

	var state CoordinatorState

	if err := gob.NewDecoder(file).Decode(&state); err != nil {
		return err
	}

	c.files = state.Files
	c.mapWorkers = state.MapWorkers
	c.redWorkers = state.RedWorkers
	c.mapOutputs = state.MapOutputs

	return nil
}

func (c *Coordinator) saveState() error {
	state := CoordinatorState{
		Files:      c.files,
		MapWorkers: c.mapWorkers,
		RedWorkers: c.redWorkers,
		MapOutputs: c.mapOutputs,
	}

	tmpFile := "coordinator-state.tmp"
	stateFile := "coordinator-state.gob"

	file, err := os.Create(tmpFile)
	if err != nil {
		return err
	}

	err = gob.NewEncoder(file).Encode(state)
	file.Close()

	if err != nil {
		os.Remove(tmpFile)
		return err
	}

	return os.Rename(tmpFile, stateFile)
}

func averageProgress(workers []WorkerObject) (float64, error) {
	var total float64
	count := 0

	for _, worker := range workers {
		if worker.State == StateRunning && !worker.Speculative {
			total += worker.Progress
			count++
		}
	}
	if count == 0 {
		return 0, fmt.Errorf("no running workers")
	}

	return total / float64(count), nil
}

// Your code here -- RPC handlers for the worker to call.
func (c *Coordinator) RequestTask(args *ExampleArgs, reply *FileReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	nextWorker := -1

	if c.doneMapLocked() {
		// switch between map and r workers
		for i, worker := range c.redWorkers {
			if worker.State == StateWaiting {
				nextWorker = i
				break
			}
			// hindra spekulativa och redan körande program från att starta ny worker
			if !worker.Speculative && worker.State == StateRunning {
				// Om worker är långsammare än tillåtna diffen kör vi igång en till worker
				progress, err := averageProgress(c.redWorkers)
				if err != nil {
					break
				}
				if progress-worker.Progress > ALLOWED_WORKER_DIFF {
					c.redWorkers[i].Speculative = true
					nextWorker = i
					break
				}
			}
		}
		if nextWorker == -1 {
			*reply = FileReply{WorkerId: -1, WorkType: Waiting}
			return nil
		}
		inputFiles := make([]FileData, 0, len(c.mapWorkers))
		for i := range c.mapWorkers {
			if nextWorker >= len(c.mapOutputs[i]) {
				return fmt.Errorf("missing intermediate data for map task %d, reduce task %d", i, nextWorker)
			}
			inputFiles = append(inputFiles, c.mapOutputs[i][nextWorker])
		}
		*reply = FileReply{
			Files:    inputFiles,
			WorkerId: nextWorker,
			WorkType: ReduceWork,
			NReduce:  len(c.redWorkers),
		}
		c.redWorkers[nextWorker].State = StateRunning
		c.redWorkers[nextWorker].TimeStamp = time.Now()

		// spara state för att hantera krash
		if err := c.saveState(); err != nil {
			return err
		}

		return nil
	}

	// assign map worker
	for i, worker := range c.mapWorkers {
		if worker.State == StateWaiting {
			nextWorker = i
			break
		}
		if !worker.Speculative && worker.State == StateRunning {
			// Om worker är långsammare än tillåtna diffen kör vi igång en till worker
			progress, err := averageProgress(c.mapWorkers)
			if err != nil {
				break
			}
			if progress-worker.Progress > ALLOWED_WORKER_DIFF {
				c.mapWorkers[i].Speculative = true
				nextWorker = i
				break
			}
		}
	}

	if nextWorker == -1 {
		*reply = FileReply{WorkerId: -1, WorkType: Waiting}
		return nil
	}

	data, err := os.ReadFile(c.files[nextWorker])
	if err != nil {
		return fmt.Errorf("read input file %q: %w", c.files[nextWorker], err)
	}
	*reply = FileReply{
		Files:    []FileData{{Name: c.files[nextWorker], Data: data}},
		WorkerId: nextWorker,
		WorkType: MapWork,
		NReduce:  len(c.redWorkers),
	}
	c.mapWorkers[nextWorker].State = StateRunning
	c.mapWorkers[nextWorker].TimeStamp = time.Now()

	// spara state för att hantera krash
	if err := c.saveState(); err != nil {
		return err
	}

	return nil
}

type ProgressArgs struct {
	WorkerId int
	WorkType WorkType
	Progress float64
}

type ProgressReply struct {
}

func (c *Coordinator) ReportProgress(args *ProgressArgs, reply *ProgressReply) error {

	c.mu.Lock()
	defer c.mu.Unlock()

	var workers []WorkerObject

	switch args.WorkType {
	case MapWork:
		workers = c.mapWorkers
	case ReduceWork:
		workers = c.redWorkers
	default:
		return fmt.Errorf("invalid work type")
	}

	workers[args.WorkerId].TimeStamp = time.Now()

	if workers[args.WorkerId].Speculative {
		// Ignorera progress från specualtive då de ändå inte får en ny worker
		return nil
	}
	if args.WorkerId < 0 || args.WorkerId >= len(workers) {
		return fmt.Errorf("invalid task ID %d", args.WorkerId)
	}
	workers[args.WorkerId].Progress = args.Progress

	return nil
}

func (c *Coordinator) FinishTask(args *WorkerFinishArg, reply *FileReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	fmt.Printf("%v", args.WorkerId)
	switch args.WorkType {
	case MapWork:
		// (2.2) Måste finnas då en omstartad coordinator kanske kör igång en ny map worker medans den gamla fortfarande kör
		if c.mapWorkers[args.WorkerId].State == StateDone {
			fmt.Printf("Map worker %d already finished, ignoring duplicate finish request\n", args.WorkerId)
			return nil
		}
		if args.WorkerId < 0 || args.WorkerId >= len(c.mapWorkers) {
			return fmt.Errorf("invalid map worker id %d", args.WorkerId)
		}
		if len(args.Files) != len(c.redWorkers) {
			return fmt.Errorf("map worker %d returned %d buckets; want %d", args.WorkerId, len(args.Files), len(c.redWorkers))
		}
		c.mapOutputs[args.WorkerId] = args.Files

		// skriv till disk för att kunna starta om coordinatorn utan att förlora data
		c.mapWorkers[args.WorkerId].State = StateDone
		c.mapWorkers[args.WorkerId].Speculative = false
		c.mapWorkers[args.WorkerId].Progress = 0

		// spara state för att hantera krash
		if err := c.saveState(); err != nil {
			return err
		}

	case ReduceWork:
		if args.WorkerId < 0 || args.WorkerId >= len(c.redWorkers) {
			return fmt.Errorf("invalid reduce worker id %d", args.WorkerId)
		}
		if len(args.Files) != 1 {
			return fmt.Errorf("reduce worker %d returned %d output files; want 1", args.WorkerId, len(args.Files))
		}
		outputName := fmt.Sprintf("mr-out-%d", args.WorkerId)
		if err := os.WriteFile(outputName, args.Files[0].Data, 0644); err != nil {
			return fmt.Errorf("write reduce output %q: %w", outputName, err)
		}
		c.redWorkers[args.WorkerId].State = StateDone
		c.redWorkers[args.WorkerId].Speculative = false
		c.redWorkers[args.WorkerId].Progress = 0
		// spara state för att hantera krash
		if err := c.saveState(); err != nil {
			return err
		}

	default:
		return fmt.Errorf("invalid work type %d", args.WorkType)
	}

	return nil
}

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server() {
	rpcServer := rpc.NewServer()
	if err := rpcServer.Register(c); err != nil {
		log.Fatal("register coordinator:", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc(rpc.DefaultRPCPath, rpcServer.ServeHTTP)

	l, e := net.Listen("tcp", ":1234")
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go func() {
		if err := http.Serve(l, mux); err != nil {
			log.Printf("HTTP serve error: %v", err)
		}
	}()
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the enertire job has finished.
func (c *Coordinator) DoneMap() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.doneMapLocked()
}

func (c *Coordinator) doneMapLocked() bool {
	ret := true
	for _, work := range c.mapWorkers {
		if work.State != StateDone {
			ret = false
			break
		}
	}
	// Your code here.

	return ret
}

func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	// hanterar timeout för map och reduce workers för att hantera crashar
	for i := range c.mapWorkers {
		worker := &c.mapWorkers[i]
		if worker.State == StateRunning && time.Since(worker.TimeStamp) > TIMEOUT_DELAY {
			worker.State = StateWaiting
		}
	}
	for i := range c.redWorkers {
		worker := &c.redWorkers[i]
		if worker.State == StateRunning && time.Since(worker.TimeStamp) > TIMEOUT_DELAY {
			worker.State = StateWaiting
		}
	}
	ret := c.doneMapLocked()

	for _, worker := range c.redWorkers {
		if worker.State != StateDone {
			ret = false
			break
		}
	}
	// Your code here.

	return ret
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{}
	err := c.loadState()

	if err == nil {
		if !os.IsNotExist(err) {
			log.Fatalf("failed to load coordinator state: %v", err)
		}

		log.Println("Recovered coordinator state!")

		// Hämta från gamla coordinator state
		for i := range c.mapWorkers {
			if c.mapWorkers[i].State == StateRunning {
				c.mapWorkers[i].State = StateWaiting
			}
		}

		for i := range c.redWorkers {
			if c.redWorkers[i].State == StateRunning {
				c.redWorkers[i].State = StateWaiting
			}
		}
		c.server()
		return &c
	}
	c = Coordinator{
		files:      files,
		mapOutputs: make([][]FileData, len(files)),
	}
	c.mapWorkers = make([]WorkerObject, len(files))
	c.redWorkers = make([]WorkerObject, nReduce)

	c.server()
	return &c
}

// func CreateWordArr(workerNum int) []string {
// 	var words []string
// 	files := []string{"../pg-being_earnest.txt",
// 		"../pg-dorian_gray.txt",
// 		"../pg-frankenstein.txt",
// 		"../pg-grimm.txt",
// 		"../pg-huckleberry_finn.txt",
// 		"../pg-metamorphosis.txt",
// 		"../pg-sherlock_holmes.txt",
// 		"../pg-tom_sawyer.txt"}
// 	for _, filename := range files {
// 		data, err := os.ReadFile(filename)
// 		if err != nil {
// 			panic(err)
// 		}
// 		// strings.Fields splits on whitespace
// 		fileWords := strings.Fields(string(data))
// 		words = append(words, fileWords...)
// 	}

// 	var splitWords []string

// 	for i := 0; i < workerNum; i++ {
// 		start := i * len(words) / workerNum
// 		end := (i + 1) * len(words) / workerNum
// 		contents := strings.Join(words[start:end], " ")
// 		splitWords = append(splitWords, contents)
// 	}

// 	return splitWords
// }
