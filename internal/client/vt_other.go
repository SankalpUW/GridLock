//go:build !windows

package client

// enableVT is a no-op outside Windows: Unix terminals speak ANSI natively.
func enableVT() error { return nil }
