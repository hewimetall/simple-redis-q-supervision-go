//go:build !linux

package supervisor

import (
	"context"
	"errors"
)

// Run is the Linux parent. Other systems have no memfd or pidfd contract to keep.
func Run(context.Context, Options) error {
	return errors.New("the supervisor runs on Linux")
}
