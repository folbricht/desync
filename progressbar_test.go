package desync

import (
	"bytes"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestProgressBar(t *testing.T) {
	tests := map[string]struct {
		parsable bool
		width    int
		total    int
		expected []string
	}{
		"bar": {
			width: 40,
			total: 200,
			expected: []string{
				"\rTest [-------------------------]   0.00%",
				"\rTest [====>-------------]  25.00% 03m00s",
				"\rTest [=============>----]  75.00% 00m20s",
				"\rTest [====================] 100.00% 1m5s\n",
			},
		},
		"too narrow for a bar": {
			width: 15,
			total: 200,
			expected: []string{
				"\rTest    0.00%  ",
				"\rTest   25.00% 03m00s",
				"\rTest   75.00% 00m20s",
				"\rTest  100.00% 1m5s\n",
			},
		},
		"no terminal": {
			total: 200,
			expected: []string{
				"\rTest    0.00%",
				"\rTest   25.00% 03m00s",
				"\rTest   75.00% 00m20s",
				"\rTest  100.00% 1m5s\n",
			},
		},
		"parsable": {
			parsable: true,
			total:    200,
			expected: []string{
				"Test    0.00%\n",
				"Test   25.00% 03m00s\n",
				"Test   75.00% 00m20s\n",
				"Test  100.00% 1m5s\n",
			},
		},
		"unknown total": {
			width: 20,
			expected: []string{
				"\rTest [-------------]",
				"\rTest [-------------]",
				"\rTest [-------------]",
				"\rTest [--------] 1m5s\n",
			},
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var out bytes.Buffer
				p := newProgressBar(&out, "Test ", test.parsable, func() int { return test.width })
				// Only look at some of the updates
				p.interval = time.Minute

				p.SetTotal(test.total)
				p.Start()
				synctest.Wait()
				require.Equal(t, test.expected[0], out.String())

				out.Reset()
				p.Set(49)
				require.Equal(t, 50, p.Increment())
				time.Sleep(time.Minute)
				synctest.Wait()
				require.Equal(t, test.expected[1], out.String())

				// Call this directly to not have to wait for another minute
				out.Reset()
				n, err := p.Write(make([]byte, 100))
				require.NoError(t, err)
				require.Equal(t, 100, n)
				p.mu.Lock()
				p.print()
				p.mu.Unlock()
				require.Equal(t, test.expected[2], out.String())

				out.Reset()
				time.Sleep(5 * time.Second)
				require.Equal(t, 200, p.Add(50))
				p.Finish()
				require.Equal(t, test.expected[3], out.String())

				// Nothing is written once it's finished
				out.Reset()
				p.Finish()
				p.Start()
				time.Sleep(5 * time.Minute)
				synctest.Wait()
				require.Empty(t, out.String())
			})
		})
	}
}

// The state is updated without being asked to.
func TestProgressBarInterval(t *testing.T) {
	for name, test := range map[string]struct {
		parsable bool
		expected int
	}{
		"bar":      {parsable: false, expected: 1 + 5 + 1},
		"parsable": {parsable: true, expected: 1 + 2 + 1},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var out bytes.Buffer
				p := newProgressBar(&out, "", test.parsable, func() int { return 0 })
				p.SetTotal(10)
				p.Start()
				time.Sleep(time.Second + time.Millisecond)
				p.Finish()
				require.Equal(t, test.expected, strings.Count(out.String(), "%"))
			})
		})
	}
}

// Nothing is shown for a progress bar that's not been started.
func TestProgressBarNotStarted(t *testing.T) {
	var out bytes.Buffer
	p := newProgressBar(&out, "", false, func() int { return 80 })
	p.SetTotal(10)
	p.Add(5)
	p.Finish()
	require.Empty(t, out.String())
}

func TestProgressBarConcurrentUse(t *testing.T) {
	p := newProgressBar(io.Discard, "", false, func() int { return 80 })
	p.interval = time.Microsecond
	p.SetTotal(1000)
	p.Start()
	done := make(chan struct{})
	for range 10 {
		go func() {
			defer func() { done <- struct{}{} }()
			for range 100 {
				p.Increment()
			}
		}()
	}
	for range 10 {
		<-done
	}
	p.Finish()
	require.EqualValues(t, 1000, p.current.Load())
}

func TestFormatTimeLeft(t *testing.T) {
	for d, expected := range map[time.Duration]string{
		time.Second:                          "00m01s",
		65 * time.Second:                     "01m05s",
		time.Hour + 2*time.Minute:            "1h02m00s",
		50*time.Hour + 3*time.Second:         "2d2h00m03s",
		48*time.Hour + 5*time.Minute:         "2d05m00s",
		23*time.Hour + 59*time.Minute + 59e9: "23h59m59s",
	} {
		require.Equal(t, expected, formatTimeLeft(d))
	}
}

func TestFormatBar(t *testing.T) {
	for _, test := range []struct {
		current, total int64
		width          int
		expected       string
	}{
		{0, 10, 12, "[----------]"},
		{1, 10, 12, "[>---------]"},
		{5, 10, 12, "[====>-----]"},
		{10, 10, 12, "[==========]"},
		{15, 10, 12, "[==========]"}, // more than expected
		{5, 0, 12, "[----------]"},
		{5, 10, 3, "[=]"},
		{5, 10, 2, ""},
		{5, 10, 0, ""},
	} {
		require.Equal(t, test.expected, formatBar(test.current, test.total, test.width), "%d/%d in %d", test.current, test.total, test.width)
	}
}
