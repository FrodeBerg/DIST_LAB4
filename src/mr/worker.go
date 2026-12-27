package mr

import (
	"bytes"
	"fmt"
	"hash/fnv"
	"log"
	"net/rpc"
	"sort"
	"strings"
	"time"
)

const COORDINATOR_RETRY_TIMEOUT = 2 * time.Second

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// hjäkpfunktion
func reportProgress(workerId int, workType WorkType, progress float64) {
	args := ProgressArgs{
		WorkerId: workerId,
		WorkType: workType,
		Progress: progress,
	}
	reply := ProgressReply{}

	call("Coordinator.ReportProgress", &args, &reply)
}

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue, reducef func(string, []string) string) {

	// Your worker implementation here.

	for {

		args := ExampleArgs{}
		reply := FileReply{}
		ok := call("Coordinator.RequestTask", &args, &reply)

		if !ok {
			continue
		}

		var completedFiles []FileData

		switch reply.WorkType {
		case Waiting:
			continue
		case MapWork:
			intermediate := make([]KeyValue, 0)

			buckets := make([][]KeyValue, reply.NReduce)
			// Buckets: [[Alla bucket 0 som en reduce kollar på], [alla bucket 1 som nästa reduce kollar på]]

			reportProgress(reply.WorkerId, MapWork, 0.0) // Kika över alla dessa

			for _, fileData := range reply.Files {
				kva := mapf(fileData.Name, string(fileData.Data))
				intermediate = append(intermediate, kva...)
			}
			reportProgress(reply.WorkerId, MapWork, 0.5) // Kika över alla dessa

			// Read all kv pairs in intermediate
			// For each, hash the key (the word), that gives the index for which bucket to use (all 0s, all 1s) etc
			// Then, append to bucket n, the word we are currently looking at.
			for _, kv := range intermediate {
				bucketIndex := ihash(kv.Key) % reply.NReduce
				buckets[bucketIndex] = append(buckets[bucketIndex], kv)
			}
			reportProgress(reply.WorkerId, MapWork, 0.8) // Kika över alla dessa

			completedFiles = make([]FileData, len(buckets))
			for i, bucket := range buckets {
				var data bytes.Buffer
				for _, kv := range bucket {
					fmt.Fprintf(&data, "%v %v\n", kv.Key, kv.Value)
				}
				completedFiles[i] = FileData{
					Name: fmt.Sprintf("m_%d/r_%d", reply.WorkerId, i),
					Data: data.Bytes(),
				}
			}
			reportProgress(reply.WorkerId, MapWork, 1.0) // Kika över alla dessa

		case ReduceWork:
			intermediate := make([]KeyValue, 0)
			totalFiles := len(reply.Files)
			reportProgress(reply.WorkerId, ReduceWork, 0.0)
			for i, fileData := range reply.Files {

				// for each line extract kv pair
				for _, line := range strings.Split(string(fileData.Data), "\n") {
					// prevent crash on last line due to empty last line
					if strings.TrimSpace(line) == "" {
						continue
					}
					kvLine := strings.Split(line, " ")
					key := kvLine[0]
					value := kvLine[1]
					kvp := KeyValue{key, value}
					intermediate = append(intermediate, kvp)
				}
				// Progress upp till 40% resten görs i nästa loop och sortering
				progress := 0.4 * float64(i+1) / float64(totalFiles)
				reportProgress(reply.WorkerId, ReduceWork, progress)
			}
			// Kolla över hur sorten funkar här så vi förstår.
			sort.Slice(intermediate, func(i, j int) bool {
				return intermediate[i].Key < intermediate[j].Key
			})
			reducedPairs := make([]KeyValue, 0)             // kv with counted values {cat: 7, dog: 3}
			reportProgress(reply.WorkerId, ReduceWork, 0.5) // 50% när allt är sorterat och klart

			i := 0
			totalPairs := len(intermediate)
			for i < totalPairs {
				j := i + 1
				for j < totalPairs && intermediate[j].Key == intermediate[i].Key {
					j++
				}
				values := []string{}
				for k := i; k < j; k++ {
					values = append(values, intermediate[k].Value)
				}
				value := reducef(intermediate[i].Key, values)
				kv := KeyValue{intermediate[i].Key, value}
				reducedPairs = append(reducedPairs, kv)
				i = j
				if totalPairs > 0 {
					// progress från 50% till 100%
					progress := 0.5 + 0.5*float64(i)/float64(totalPairs)
					reportProgress(reply.WorkerId, ReduceWork, progress)
				}
			}

			var output bytes.Buffer
			for _, kv := range reducedPairs {
				fmt.Fprintf(&output, "%v %v\n", kv.Key, kv.Value)
			}
			completedFiles = []FileData{{
				Name: fmt.Sprintf("mr-out-%d", reply.WorkerId),
				Data: output.Bytes(),
			}}
		}

		// Communicate to coordinator that we have finished
		finishArg := WorkerFinishArg{
			WorkerId: reply.WorkerId,
			WorkType: reply.WorkType,
			Files:    completedFiles,
		}

		finishOk := false
		// 2.2 handle Coordinator failure
		for !finishOk {
			finishOk = call("Coordinator.FinishTask", &finishArg, &reply)
			if !finishOk {
				log.Printf("Worker %d failed to report completion of task %v. Retrying in %v...\n", finishArg.WorkerId, finishArg.WorkType, COORDINATOR_RETRY_TIMEOUT)
				time.Sleep(COORDINATOR_RETRY_TIMEOUT)
			}
		}
		// if ok {
		// 	// fmt.Printf("reply.workerId %v\n", finishArg.WorkerId)
		// } else {
		// 	fmt.Printf("call failed!\n")
		// }
	}

}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	c, err := rpc.DialHTTP("tcp", coordinatorAddress)
	if err != nil {
		return false
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
