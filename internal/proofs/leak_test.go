package proofs

import (
	"runtime"
	"testing"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	var options []goleak.Option
	if runtime.GOOS == "js" {
		options = append(options, goleak.IgnoreAnyFunction("runtime.handleEvent"))
	}
	goleak.VerifyTestMain(m, options...)
}
