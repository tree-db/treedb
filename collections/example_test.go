package collections_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"treedb.dev/collections"
	"treedb.dev/engine/db"
)

func ExampleCollectionManager() {
	dir, err := os.MkdirTemp("", "treedb-collections-example-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	store, err := db.Open(db.Options{Dir: dir, CommandWAL: true})
	if err != nil {
		panic(err)
	}
	defer store.Close()

	mgr := collections.NewCollectionManager(store)
	defer mgr.Close()

	_, err = mgr.CreateCollection(&collections.CollectionMeta{
		Name: "customers",
		Indexes: []collections.IndexDefinition{{
			Name:      "email",
			Field:     "email",
			ValueType: collections.IndexValueString,
			Unique:    true,
		}},
	})
	if err != nil {
		panic(err)
	}

	customers, err := mgr.OpenCollection("customers")
	if err != nil {
		panic(err)
	}

	_, err = customers.InsertBatch(
		[][]byte{[]byte("u1"), []byte("u2")},
		[][]byte{
			[]byte(`{"name":"Ada","email":"ada@example.com"}`),
			[]byte(`{"name":"Grace","email":"grace@example.com"}`),
		},
	)
	if err != nil {
		panic(err)
	}

	ids, err := customers.FindByIndex("email", "ada@example.com")
	if err != nil {
		panic(err)
	}
	doc, err := customers.Get(ids[0])
	if err != nil {
		panic(err)
	}
	var profile struct{ Name string }
	if err := json.Unmarshal(doc, &profile); err != nil {
		panic(err)
	}
	fmt.Printf("Found %s (%s)\n", profile.Name, ids[0])

	_, err = customers.Insert([]byte("u3"), []byte(`{"email":"ada@example.com"}`))
	if errors.Is(err, collections.ErrUniqueIndexConflict) {
		fmt.Println("Duplicate email rejected")
	}

	// Output:
	// Found Ada (u1)
	// Duplicate email rejected
}
