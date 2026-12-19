package mongogateway

import (
	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
)

func openStandaloneJournalReceiptFixture(opts StandaloneOptions) (*StandaloneServer, error) {
	if opts.Profile == treedb.ProfileCommandWALDurable {
		restore := commitlog.UseFixedWALOnAPFSForTest(backenddb.WALDirPath(opts.Dir))
		defer restore()
	}
	return OpenStandaloneServer(opts)
}
