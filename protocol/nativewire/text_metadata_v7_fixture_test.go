package nativewire

import (
	"testing"

	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
)

func textMetadataV7Fixture(format collections.DocumentFormat, version collections.TextIndexVersion) collections.CollectionMeta {
	return collections.CollectionMeta{
		Name:    "articles",
		Options: collections.CollectionOptions{DocumentFormat: format, DataRootStoragePolicy: collections.RootStorageCompressed, IndexStateStoragePolicy: collections.RootStorageCompressed, DisableBufferedIndexedAsyncFlush: true},
		TextIndexes: []collections.TextIndexDefinition{{
			Name: "content", Fields: []collections.TextIndexField{{Field: "title", Weight: 3.5}, {Field: "body", Weight: 0.75}},
			Analyzer: collections.TextAnalyzerSimple, AnalyzerOptions: &collections.TextAnalyzerOptions{StopWords: []string{"and", "the"}},
			Version: version, Rollout: collections.TextIndexRolloutPrimary, StorePositions: true, StoreOffsets: true,
			StoragePolicy: collections.RootStorageCompressed, SchemaGeneration: 17,
		}},
	}
}

func serveTextMetadataV7CommandWALPipe(t *testing.T) (*Client, *Server, *collections.CollectionManager, *backenddb.DB) {
	t.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), CommandWAL: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	mgr := collections.NewCollectionManager(db)
	server := NewServer(ServerOptions{Collections: mgr, Backend: db})
	client, _ := servePipe(t, server)
	return client, server, mgr, db
}
