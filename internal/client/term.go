package client

import (
	"fmt"
	"os"

	"golang.org/x/term"
)

// Terminal owns raw-mode setup/teardown and the keyboard reader goroutine.
type Terminal struct {
	oldState *term.State
}

// Open puts stdin into raw mode (and enables VT processing on Windows
// consoles). Always pair with Close — including on panic — or the user's
// shell is left unusable.
func OpenTerminal() (*Terminal, error) {
	if err := enableVT(); err != nil {
		return nil, fmt.Errorf("terminal does not support ANSI: %w", err)
	}
	old, err := term.MakeRaw(int(os.Stdin.Fd()))
	if err != nil {
		return nil, fmt.Errorf("raw mode: %w", err)
	}
	return &Terminal{oldState: old}, nil
}

func (t *Terminal) Close() {
	if t.oldState != nil {
		term.Restore(int(os.Stdin.Fd()), t.oldState)
	}
}

// ReadKeys reads stdin and forwards normalized key bytes to keys. Arrow
// keys (ESC [ A/B/C/D) are translated to wasd so both work. Runs until
// stdin errors; intended as a goroutine.
func ReadKeys(keys chan<- byte) {
	arrowToKey := map[byte]byte{'A': 'w', 'B': 's', 'C': 'd', 'D': 'a'}
	buf := make([]byte, 64)
	// esc tracks a partial escape sequence across reads: 0 = none,
	// 1 = saw ESC, 2 = saw ESC [.
	esc := 0
	for {
		n, err := os.Stdin.Read(buf)
		if err != nil {
			return
		}
		for _, b := range buf[:n] {
			switch esc {
			case 1:
				if b == '[' {
					esc = 2
				} else {
					esc = 0
				}
				continue
			case 2:
				esc = 0
				if k, ok := arrowToKey[b]; ok {
					select {
					case keys <- k:
					default:
					}
				}
				continue
			}
			if b == 0x1b {
				esc = 1
				continue
			}
			select {
			case keys <- b:
			default: // never block the reader on a full channel
			}
		}
	}
}
