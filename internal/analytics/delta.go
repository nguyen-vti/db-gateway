package analytics

import "github.com/nguyen-vti/db-gateway/internal/adapter"

type delta struct {
	initialized bool
	reset       string
	previous    map[string]adapter.Observation
	seen        map[string]bool
	order       []string
	partial     bool
}

func newDelta() *delta {
	return &delta{previous: map[string]adapter.Observation{}, seen: map[string]bool{}}
}
func (d *delta) clone() *delta {
	n := newDelta()
	n.initialized = d.initialized
	n.reset = d.reset
	n.partial = d.partial
	for k, v := range d.previous {
		n.previous[k] = v
	}
	for k, v := range d.seen {
		n.seen[k] = v
	}
	n.order = append([]string(nil), d.order...)
	return n
}
func (d *delta) Take(s adapter.Snapshot) []adapter.Observation {
	out := []adapter.Observation{}
	first := !d.initialized
	d.initialized = true
	if s.Cumulative {
		reset := d.reset != s.Reset
		next := map[string]adapter.Observation{}
		for _, o := range s.Observations {
			if o.Key == "" {
				continue
			}
			if _, ok := next[o.Key]; ok {
				continue
			}
			next[o.Key] = o
			if first || reset {
				continue
			}
			prev, ok := d.previous[o.Key]
			if ok {
				if o.Calls < prev.Calls || o.TotalMS < prev.TotalMS || o.Rows < prev.Rows || o.Scanned < prev.Scanned {
					continue
				}
				o.Calls -= prev.Calls
				o.TotalMS -= prev.TotalMS
				o.Rows -= prev.Rows
				o.Scanned -= prev.Scanned
			} else if d.partial || s.Truncated {
				continue
			}
			if o.Calls > 0 {
				out = append(out, o)
			}
		}
		d.previous = next
		d.reset = s.Reset
		d.partial = s.Truncated
		return out
	}
	for _, o := range s.Observations {
		if o.Key == "" || d.seen[o.Key] {
			continue
		}
		d.seen[o.Key] = true
		d.order = append(d.order, o.Key)
		if !first {
			out = append(out, o)
		}
	}
	if len(d.order) > 32768 {
		n := len(d.order) - 32768
		for _, k := range d.order[:n] {
			delete(d.seen, k)
		}
		d.order = append([]string(nil), d.order[n:]...)
	}
	return out
}
