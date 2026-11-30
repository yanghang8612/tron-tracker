package types

import (
	"database/sql/driver"
	"encoding/json"
	"math/bits"
	"slices"
	"strconv"
	"strings"
)

type TransferStats struct {
	vals []uint
}

func NewTransferStats() TransferStats {
	return TransferStats{vals: []uint{0}}
}

func (ts *TransferStats) MarshalJSON() ([]byte, error) {
	valsForMarshal := make([]uint, 18)
	for i := 0; i < 18; i++ {
		if ts.isMarked(i) {
			valsForMarshal[i] = ts.Get(i)
		}
	}
	return json.Marshal(valsForMarshal)
}

func (ts *TransferStats) Scan(value interface{}) error {
	valStr := string(value.([]byte))
	vals := strings.Split(valStr, ",")

	if strings.HasPrefix(valStr, ",") {
		for _, val := range vals[1:] {
			count, _ := strconv.Atoi(val)
			ts.vals = append(ts.vals, uint(count))
		}
	} else {
		ts.vals = []uint{0}
		for i, val := range vals {
			count, _ := strconv.Atoi(val)
			if count > 0 {
				ts.Add(i, uint(count))
			}
		}
	}

	return nil
}

func (ts TransferStats) Value() (driver.Value, error) {
	res := strings.Builder{}
	res.WriteString(",")

	for i, count := range ts.vals {
		res.WriteString(strconv.Itoa(int(count)))
		if i != len(ts.vals)-1 {
			res.WriteString(",")
		}
	}

	return res.String(), nil
}

func (ts *TransferStats) Add(length int, count uint) {
	// The on-disk bitmap cannot represent these lengths. Inserting a counter
	// would leave it unmarked and grow the slice on every such transfer.
	if length < 0 || length >= bits.UintSize {
		return
	}
	if !ts.isMarked(length) {
		ts.mark(length)
	}
	ts.vals[ts.index(length)] += count
}

func (ts *TransferStats) Get(length int) uint {
	if !ts.isMarked(length) {
		return 0
	}
	return ts.vals[ts.index(length)]
}

func (ts *TransferStats) Merge(other *TransferStats) {
	for length := 1; length <= 18; length++ {
		if other.isMarked(length) {
			count := other.Get(length)
			ts.Add(length, count)
		}
	}
}

func (ts *TransferStats) isMarked(length int) bool {
	return len(ts.vals) > 0 && (ts.vals[0]&(1<<length)) != 0
}

func (ts *TransferStats) mark(length int) {
	if len(ts.vals) == 0 {
		ts.vals = []uint{0}
	}
	ts.vals[0] |= 1 << length
	index := ts.index(length)
	ts.vals = slices.Insert(ts.vals, index, 0)
}

func (ts *TransferStats) index(length int) int {
	index := 1
	for i := 1; i < length; i++ {
		if ts.isMarked(i) {
			index++
		}
	}
	return index
}
