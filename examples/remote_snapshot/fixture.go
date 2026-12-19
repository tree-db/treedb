//go:build !js

// Command remote_snapshot builds a small standalone HTTP fixture.
package main

import (
	"bytes"
	"context"
	"log"
	"os"

	"treedb.dev"
	"treedb.dev/objstore"
)

func main() {
	if len(os.Args) != 2 {
		log.Fatal("pass a destination")
	}
	src, err := os.MkdirTemp("", "remote-source-")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(src)
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, src)
	opts.ValueLog.PointerThreshold = 64
	db, err := treedb.Open(opts)
	if err != nil {
		log.Fatal(err)
	}
	if err = db.SetSync([]byte("key"), bytes.Repeat([]byte("a"), 4096)); err != nil {
		log.Fatal(err)
	}
	if err = db.Close(); err != nil {
		log.Fatal(err)
	}
	if _, err = objstore.ExportStatic(context.Background(), src, os.Args[1]); err != nil {
		log.Fatal(err)
	}
}
