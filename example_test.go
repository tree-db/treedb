package treedb_test

import (
	"fmt"
	"os"

	treedb "treedb.dev"
)

func ExampleOpen() {
	dir, err := os.MkdirTemp("", "treedb-example-open-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, dir))
	if err != nil {
		panic(err)
	}
	defer db.Close()

	if err := db.SetSync([]byte("city:hnl"), []byte("Honolulu")); err != nil {
		panic(err)
	}

	val, err := db.Get([]byte("city:hnl"))
	if err != nil {
		panic(err)
	}
	fmt.Println(string(val))

	// Output:
	// Honolulu
}

func ExampleDB_NewBatch() {
	dir, err := os.MkdirTemp("", "treedb-example-batch-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, dir))
	if err != nil {
		panic(err)
	}
	defer db.Close()

	batch := db.NewBatch()
	defer batch.Close()

	if err := batch.Set([]byte("city:hnl"), []byte("Honolulu")); err != nil {
		panic(err)
	}
	if err := batch.Set([]byte("city:lih"), []byte("Lihue")); err != nil {
		panic(err)
	}
	if err := batch.WriteSync(); err != nil {
		panic(err)
	}

	val, err := db.Get([]byte("city:lih"))
	if err != nil {
		panic(err)
	}
	fmt.Println(string(val))

	// Output:
	// Lihue
}

func ExampleDB_Iterator() {
	dir, err := os.MkdirTemp("", "treedb-example-iter-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, dir))
	if err != nil {
		panic(err)
	}
	defer db.Close()

	for _, kv := range [][2]string{
		{"city:hnl", "Honolulu"},
		{"city:lih", "Lihue"},
		{"city:ogg", "Kahului"},
	} {
		if err := db.Set([]byte(kv[0]), []byte(kv[1])); err != nil {
			panic(err)
		}
	}

	it, err := db.Iterator([]byte("city:hnl"), []byte("city:ogg"))
	if err != nil {
		panic(err)
	}
	defer it.Close()

	for ; it.Valid(); it.Next() {
		fmt.Printf("%s=%s\n", it.Key(), it.Value())
	}
	if err := it.Error(); err != nil {
		panic(err)
	}

	// Output:
	// city:hnl=Honolulu
	// city:lih=Lihue
}
