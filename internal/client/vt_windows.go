//go:build windows

package client

import (
	"os"

	"golang.org/x/sys/windows"
)

// enableVT turns on ANSI escape processing for stdout. Windows Terminal has
// it on by default, but classic conhost needs the console mode flag.
func enableVT() error {
	handle := windows.Handle(os.Stdout.Fd())
	var mode uint32
	if err := windows.GetConsoleMode(handle, &mode); err != nil {
		// Not a console (piped output): nothing to enable.
		return nil
	}
	mode |= windows.ENABLE_VIRTUAL_TERMINAL_PROCESSING
	return windows.SetConsoleMode(handle, mode)
}
