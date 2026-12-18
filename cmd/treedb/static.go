package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"treedb.dev/objstore"
)

func runStaticExport(dir string, args []string) {
	flags := flag.NewFlagSet("snapshot-export", flag.ExitOnError)
	dst := flags.String("output", "", "Dedicated static directory outside the closed database")
	flags.Parse(args)
	if flags.NArg() != 0 || *dst == "" {
		flags.Usage()
		os.Exit(2)
	}
	m, err := objstore.ExportStatic(context.Background(), dir, *dst)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("Published %s with %d remote segments\n", m.SnapshotID, len(m.RemoteSegments))
}
