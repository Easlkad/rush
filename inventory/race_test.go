//go:build race

package inventory_test

// raced: the race detector slows the buyers, so fewer of the late
// payments meet the sweep.
const raced = true
