// Command admin is a CLI for the router's Admin service (M5), at VS_ROUTER_ADDR.
//
//	admin status                  per-replica reachability, applied offsets, live counts
//	admin map                     the placement map in force (JSON)
//	admin move <partition> <shard>  reassign a partition (F6)
package main

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"text/tabwriter"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/praveenkullu/vectorstore/internal/config"
	pb "github.com/praveenkullu/vectorstore/proto/gen/go/vectorstore/v1"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "admin:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: admin status | map | move <partition> <shard>")
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient(cfg.RouterAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	admin := pb.NewAdminClient(conn)
	ctx := context.Background()

	switch args[0] {
	case "status":
		st, err := admin.ClusterStatus(ctx, &pb.ClusterStatusRequest{})
		if err != nil {
			return err
		}
		fmt.Printf("placement map v%d\n", st.PlacementMapVersion)
		w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(w, "REPLICA\tREACHABLE\tMIN_APPLIED\tMAP_VERSION\tLIVE\tQUEUE_DEPTH")
		for _, r := range st.Replicas {
			fmt.Fprintf(w, "%s-r%d\t%v\t%d\t%d\t%d\t%d\n", r.ShardId, r.ReplicaId, r.Reachable,
				r.MinAppliedOffset, r.PlacementMapVersion, r.LiveCount, r.TailBufferDepth)
		}
		return w.Flush()
	case "map":
		m, err := admin.GetPlacementMap(ctx, &pb.GetPlacementMapRequest{})
		if err != nil {
			return err
		}
		m.Centroids = nil // large and not useful on a terminal
		fmt.Println(protojson.Format(m))
		return nil
	case "move":
		if len(args) != 3 {
			return fmt.Errorf("usage: admin move <partition> <shard>")
		}
		p, err := strconv.ParseUint(args[1], 10, 32)
		if err != nil {
			return fmt.Errorf("partition: %w", err)
		}
		resp, err := admin.MovePartition(ctx, &pb.MovePartitionRequest{Partition: uint32(p), ToShard: args[2]})
		if err != nil {
			return err
		}
		fmt.Printf("partition %d: %s -> %s, placement map v%d\n", p, resp.FromShard, args[2], resp.NewVersion)
		return nil
	}
	return fmt.Errorf("unknown command %q", args[0])
}
