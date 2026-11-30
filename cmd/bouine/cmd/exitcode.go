package cmd

import (
	"errors"
	"strings"

	"github.com/spf13/pflag"
)

// Semantic exit codes (issue #967). Beyond the classic 0/1, init and
// other scriptable commands use distinct codes so agents can branch
// without parsing stderr.
const (
	ExitOK        = 0   // success
	ExitError     = 1   // generic failure
	ExitPartial   = 2   // config written but verification failed (--force)
	ExitTransient = 4   // remote unreachable / probe failed; retryable
	ExitLocal     = 5   // local error: cannot write config dir, bad kubeconfig
	ExitUsage     = 64  // command-line usage error (EX_USAGE)
	ExitCancelled = 130 // interrupted by SIGINT/SIGTERM (128 + SIGINT)
)

// exitError carries a process exit code through Cobra's error return.
type exitError struct {
	err  error
	code int
}

func (e *exitError) Error() string { return e.err.Error() }
func (e *exitError) Unwrap() error { return e.err }

// exitWith wraps err with a semantic exit code; nil err returns nil.
func exitWith(code int, err error) error {
	if err == nil {
		return nil
	}
	return &exitError{err: err, code: code}
}

// ExitCode maps an error returned by Command.Execute to a process exit
// code. Typed pflag parse errors and unknown commands are usage errors
// (64); exitError values carry their own code; everything else is 1.
func ExitCode(err error) int {
	if err == nil {
		return ExitOK
	}
	var ee *exitError
	if errors.As(err, &ee) {
		return ee.code
	}
	var ne *pflag.NotExistError
	var iv *pflag.InvalidValueError
	var is *pflag.InvalidSyntaxError
	var vr *pflag.ValueRequiredError
	switch {
	case errors.As(err, &ne),
		errors.As(err, &iv),
		errors.As(err, &is),
		errors.As(err, &vr),
		strings.HasPrefix(err.Error(), "unknown command"),
		strings.HasPrefix(err.Error(), "unknown shorthand flag"):
		return ExitUsage
	}
	return ExitError
}
