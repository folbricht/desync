package desync

import (
	"fmt"
	"io"
	"math"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"golang.org/x/term"
)

// NewProgressBar returns a progress bar that is written to STDERR. It doesn't
// show anything if that's not a terminal, unless enabled in the environment.
func NewProgressBar(prefix string) ProgressBar {
	parsable := os.Getenv("DESYNC_ENABLE_PARSABLE_PROGRESS") != ""
	if !term.IsTerminal(int(os.Stderr.Fd())) &&
		os.Getenv("DESYNC_PROGRESSBAR_ENABLED") == "" &&
		!parsable {
		return NullProgressBar{}
	}
	return newProgressBar(os.Stderr, prefix, parsable, terminalWidth)
}

// DefaultProgressBar shows the progress of an operation in a terminal, or as
// lines of text. Use NewProgressBar to create one.
type DefaultProgressBar struct {
	w        io.Writer
	prefix   string
	parsable bool       // print lines without a bar, rather than updating one in place
	width    func() int // width of the terminal, 0 if there is none
	interval time.Duration

	total   atomic.Int64
	current atomic.Int64

	mu         sync.Mutex // protects everything below, and writes to w
	startTime  time.Time
	startValue int64
	lastValue  int64
	lastChange time.Time     // when an update last found a new value
	done       chan struct{} // closed when finished, nil if not started
	finished   bool
}

func newProgressBar(w io.Writer, prefix string, parsable bool, width func() int) *DefaultProgressBar {
	p := &DefaultProgressBar{
		w:        w,
		prefix:   prefix,
		parsable: parsable,
		width:    width,
		interval: 200 * time.Millisecond,
	}
	if parsable {
		// This is likely going to a journal or redirected to a file, keep the
		// number of lines manageable.
		p.interval = 500 * time.Millisecond
	}
	return p
}

// SetTotal sets the upper bounds for the progress bar
func (p *DefaultProgressBar) SetTotal(total int) {
	p.total.Store(int64(total))
}

// Start displaying the progress bar
func (p *DefaultProgressBar) Start() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done != nil {
		return
	}
	p.done = make(chan struct{})
	p.startTime = time.Now()
	p.startValue = p.current.Load()
	p.lastValue = p.startValue
	p.lastChange = p.startTime
	p.print()
	go p.refresh()
}

// Finish prints the final state and stops updating it.
func (p *DefaultProgressBar) Finish() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done == nil || p.finished {
		return
	}
	p.finished = true
	close(p.done)
	p.print()
	if !p.parsable {
		fmt.Fprintln(p.w)
	}
}

// Increment the current value by one and return the new one.
func (p *DefaultProgressBar) Increment() int {
	return p.Add(1)
}

// Add to the current value and return the new one.
func (p *DefaultProgressBar) Add(add int) int {
	return int(p.current.Add(int64(add)))
}

// Set the current value
func (p *DefaultProgressBar) Set(current int) {
	p.current.Store(int64(current))
}

// Write adds the number of bytes to the current value. It never fails.
func (p *DefaultProgressBar) Write(b []byte) (n int, err error) {
	p.Add(len(b))
	return len(b), nil
}

// refresh prints the current state regularly until the progress bar is finished.
func (p *DefaultProgressBar) refresh() {
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	for {
		select {
		case <-p.done:
			return
		case <-ticker.C:
			p.mu.Lock()
			if !p.finished {
				p.print()
			}
			p.mu.Unlock()
		}
	}
}

// print writes the current state. Needs to be called with the lock held.
func (p *DefaultProgressBar) print() {
	current, total := p.current.Load(), p.total.Load()
	if current != p.lastValue {
		p.lastValue = current
		p.lastChange = time.Now()
	}

	var status string
	if total > 0 {
		status = fmt.Sprintf(" %6.02f%%", float64(current)/(float64(total)/100))
	}
	if p.finished {
		status += " " + time.Since(p.startTime).Truncate(time.Second).String()
	} else if left := p.timeLeft(current, total); left > 0 {
		status += " " + formatTimeLeft(left)
	}

	// Use what's left of the line for the bar, or clear it
	space := max(p.width()-utf8.RuneCountInString(p.prefix)-len(status), 0)
	if p.parsable {
		fmt.Fprintln(p.w, p.prefix+status+strings.Repeat(" ", space))
		return
	}
	bar := formatBar(current, total, space)
	fmt.Fprint(p.w, "\r"+p.prefix+bar+status+strings.Repeat(" ", space-len(bar)))
}

// timeLeft estimates the time until the total is reached, in full seconds. It's
// based on the average time it took since the start. Returns 0 if that isn't known.
func (p *DefaultProgressBar) timeLeft(current, total int64) time.Duration {
	n := current - p.startValue
	if n <= 0 || total <= 0 {
		return 0
	}
	perEntry := p.lastChange.Sub(p.startTime) / time.Duration(n)
	left := time.Duration(total-current)*perEntry - time.Since(p.lastChange)
	return left.Truncate(time.Second)
}

// formatTimeLeft returns a duration like 1d2h03m04s. Days and hours are only
// there if needed. Other programs parse this.
func formatTimeLeft(d time.Duration) string {
	const day = 24 * time.Hour
	var s string
	if d > day {
		s += fmt.Sprintf("%dd", d/day)
		d %= day
	}
	if d > time.Hour {
		s += fmt.Sprintf("%dh", d/time.Hour)
		d %= time.Hour
	}
	return s + fmt.Sprintf("%02dm%02ds", d/time.Minute, d%time.Minute/time.Second)
}

// formatBar returns a bar like [===>----] that's width characters long, or an
// empty string if that isn't enough for one.
func formatBar(current, total int64, width int) string {
	size := width - len("[]")
	if size <= 0 {
		return ""
	}
	var filled int
	if total > 0 {
		filled = int(math.Ceil(float64(current) / float64(total) * float64(size)))
		filled = min(max(filled, 0), size)
	}
	bar := strings.Repeat("=", filled)
	if filled > 0 && filled < size {
		bar = bar[1:] + ">"
	}
	return "[" + bar + strings.Repeat("-", size-filled) + "]"
}

// terminalWidth returns the number of characters that fit into a line of the
// terminal, or 0 if there is none.
func terminalWidth() int {
	width, _, err := term.GetSize(int(os.Stderr.Fd()))
	if err != nil {
		// The progress bar can be enabled without STDERR being a terminal, there
		// can still be one that it ends up in.
		tty, err := os.Open("/dev/tty")
		if err != nil {
			return 0
		}
		defer tty.Close()
		if width, _, err = term.GetSize(int(tty.Fd())); err != nil {
			return 0
		}
	}
	if runtime.GOOS == "windows" {
		// Writing to the last column can move the cursor to the next line
		width--
	}
	return width
}
