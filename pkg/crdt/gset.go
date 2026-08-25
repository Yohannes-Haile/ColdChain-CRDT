package crdt

type ExcursionEvent struct {
	Timestamp int64   `json:"timestamp"`
	DurationM int     `json:"duration_minutes"`
	TempC     float64 `json:"temp_c"`
	LoggedBy  string  `json:"logged_by"`
}

type GSet struct {
	Events map[string]ExcursionEvent `json:"events"`
}

func NewGSet() *GSet {
	return &GSet{
		Events: make(map[string]ExcursionEvent),
	}
}

func (g *GSet) Add(id string, event ExcursionEvent) {
	if g.Events == nil {
		g.Events = make(map[string]ExcursionEvent)
	}
	g.Events[id] = event
}

func (g *GSet) Merge(other *GSet) {
	if other == nil || other.Events == nil {
		return
	}
	if g.Events == nil {
		g.Events = make(map[string]ExcursionEvent)
	}
	for k, v := range other.Events {
		g.Events[k] = v
	}
}

func (g *GSet) TotalExposureMinutes(thresholdTemp float64) int {
	total := 0
	for _, event := range g.Events {
		if event.TempC >= thresholdTemp {
			total += event.DurationM
		}
	}
	return total
}
