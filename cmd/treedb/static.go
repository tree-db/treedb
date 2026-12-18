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
	public := flags.Bool("public", false, "Make new static files readable by other accounts (0644)")
	flags.Parse(args)
	if flags.NArg() != 0 || *dst == "" {
		flags.Usage()
		os.Exit(2)
	}
	m, err := objstore.ExportStaticWithOptions(context.Background(), dir, *dst, objstore.StaticOptions{PublicFiles: *public})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("Published %s with %d remote segments\n", m.SnapshotID, len(m.RemoteSegments))
}
