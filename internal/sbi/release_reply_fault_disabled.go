//go:build !ha_fault_injection

package sbi

import "context"

// Normal binaries contain no reply-loss fault injection.
func holdHAReleaseReplyForTest(context.Context) {}
