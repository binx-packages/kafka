// The franz-go side of the kafka benchmarks (kafka_bench.bx): the same
// work, timed the same way. Against the Redpanda of test.sh:
//
//	go run . produce [tuned]
//	go run . consume [tuned]
//
// Each call connects, moves 20,000 records of 100 bytes and closes; it
// prints the average microseconds per call over -n calls.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	count    = 20_000
	writeTo  = "bench-deliveries"
	readFrom = "bench-dispatch"
	broker   = "127.0.0.1:21092"
)

func parcels(topic string) []*kgo.Record {
	out := make([]*kgo.Record, count)
	for i := range out {
		v := fmt.Sprintf("colis %d Montreal->Quebec H2X-1Y4 G1R-4P5 poids 2.4kg livraison 2026-12-21T08:00 ok", i+1_000_000)
		out[i] = &kgo.Record{Topic: topic, Value: []byte(v)}
	}
	return out
}

func produce(tuned bool) error {
	opts := []kgo.Opt{kgo.SeedBrokers(broker)}
	if tuned {
		opts = append(opts, kgo.ProducerLinger(5*time.Millisecond), kgo.MaxBufferedRecords(count*2))
	}
	c, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	defer c.Close()
	var wg sync.WaitGroup
	var failed error
	var mu sync.Mutex
	for _, r := range parcels(writeTo) {
		wg.Add(1)
		c.Produce(context.Background(), r, func(_ *kgo.Record, err error) {
			if err != nil {
				mu.Lock()
				failed = err
				mu.Unlock()
			}
			wg.Done()
		})
	}
	wg.Wait()
	return failed
}

func consume(tuned bool) error {
	opts := []kgo.Opt{
		kgo.SeedBrokers(broker),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			readFrom: {0: kgo.NewOffset().AtStart(), 1: kgo.NewOffset().AtStart(), 2: kgo.NewOffset().AtStart()},
		}),
	}
	if tuned {
		opts = append(opts, kgo.FetchMaxPartitionBytes(10_000_000))
	}
	c, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	defer c.Close()
	read := 0
	for read < count {
		f := c.PollFetches(context.Background())
		if err := f.Err0(); err != nil {
			return err
		}
		read += f.NumRecords()
	}
	return nil
}

func ready() error {
	c, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		return err
	}
	defer c.Close()
	adm := kadm.NewClient(c)
	ctx := context.Background()
	adm.CreateTopic(ctx, 3, 1, nil, writeTo)
	adm.CreateTopic(ctx, 3, 1, nil, readFrom)
	ends, err := adm.ListEndOffsets(ctx, readFrom)
	if err != nil {
		return err
	}
	have := int64(0)
	ends.Each(func(o kadm.ListedOffset) { have += o.Offset })
	if have >= count {
		return nil
	}
	return c.ProduceSync(ctx, parcels(readFrom)...).FirstErr()
}

func main() {
	n := flag.Int("n", 20, "calls to average")
	flag.Parse()
	what := flag.Arg(0)
	tuned := flag.Arg(1) == "tuned"
	if err := ready(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	run := produce
	if what == "consume" {
		run = consume
	}
	run(tuned) // warm up
	start := time.Now()
	for i := 0; i < *n; i++ {
		if err := run(tuned); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	per := time.Since(start) / time.Duration(*n)
	fmt.Printf("%s %s: %d µs a call, %.0f records/s\n", what, flag.Arg(1), per.Microseconds(), float64(count)/per.Seconds())
}
