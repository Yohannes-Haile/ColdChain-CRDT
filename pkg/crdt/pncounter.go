package crdt

type PNCounter struct {
	P map[string]int `json:"p"`
	N map[string]int `json:"n"`
}

func NewPNCounter() *PNCounter {
	return &PNCounter{
		P: make(map[string]int),
		N: make(map[string]int),
	}
}

func (c *PNCounter) Inc(nodeID string, val int) {
	if c.P == nil {
		c.P = make(map[string]int)
	}
	c.P[nodeID] += val
}

func (c *PNCounter) Dec(nodeID string, val int) {
	if c.N == nil {
		c.N = make(map[string]int)
	}
	c.N[nodeID] += val
}

func (c *PNCounter) Value() int {
	sumP, sumN := 0, 0
	for _, v := range c.P {
		sumP += v
	}
	for _, v := range c.N {
		sumN += v
	}
	return sumP - sumN
}

func (c *PNCounter) Merge(other *PNCounter) {
	if other == nil {
		return
	}
	if c.P == nil {
		c.P = make(map[string]int)
	}
	if c.N == nil {
		c.N = make(map[string]int)
	}

	for k, v := range other.P {
		if v > c.P[k] {
			c.P[k] = v
		}
	}
	for k, v := range other.N {
		if v > c.N[k] {
			c.N[k] = v
		}
	}
}
