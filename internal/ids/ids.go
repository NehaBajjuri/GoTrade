// Package ids generates unique, roughly time-ordered identifiers.
package ids

import (
	"fmt"
	"strconv"
	"sync/atomic"
	"time"
)

// Generator produces IDs of the form PREFIX-<epoch>-<counter>. The epoch part
// is fixed at construction so IDs stay unique across process restarts.
type Generator struct {
	prefix string
	epoch  string
	n      atomic.Uint64
}

func New(prefix string) *Generator {
	return &Generator{prefix: prefix, epoch: strconv.FormatInt(time.Now().UnixMilli(), 36)}
}

func (g *Generator) Next() string {
	return fmt.Sprintf("%s-%s-%d", g.prefix, g.epoch, g.n.Add(1))
}
