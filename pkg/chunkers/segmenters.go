package chunkers

import (
	"encoding/csv"
	"fmt"
	"io"
	"math"
	"strconv"
)

var Segmenters = map[string]SegmenterFunc{
	"csv": readSegmensFromCSV,
}

type SegmenterFunc func(io.Reader) ([]uint64, error)

func readSegmensFromCSV(reader io.Reader) ([]uint64, error) {
	r := csv.NewReader(reader)
	r.ReuseRecord = true

	result := make([]uint64, 0, 1024)
	for {
		strValues, err := r.Read()
		if err == io.EOF {
			return result, nil
		}
		if err != nil {
			return nil, fmt.Errorf("readSegmensFromCSV: %w", err)
		}

		size, err := strconv.ParseUint(strValues[0], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("readSegmensFromCSV: %w", err)
		}
		if size == 0 || size > math.MaxInt64 {
			return nil, fmt.Errorf("readSegmensFromCSV: invalid segment size '%v'", strValues[0])
		}
		result = append(result, size)
	}
}
