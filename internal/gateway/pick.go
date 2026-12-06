package gateway

import (
	"cmp"
	"slices"

	"github.com/surajdataknight/modelmesh/internal/api"
	"github.com/surajdataknight/modelmesh/internal/config"
)

// order returns the targets to walk for this request. A model without a
// goal keeps its list order. With a goal the targets are sorted by it:
//   - fastest: lowest expected wait;
//   - cheapest: lowest price for this request (prompt estimated from the
//     body size, answer from the model's learned answer length), targets
//     with an unknown price after every priced one;
//   - best: highest quality;
//
// equal ones by expected wait, then list order. A silent target goes last,
// so it is still tried when nothing else can take the request.
func (g *Gateway) order(st *reqState) []target {
	rt := st.route
	if rt.goal == "" {
		return rt.targets
	}
	now := g.now()
	kind := kindOf(st.req.Stream)
	answer := rt.answer.get()
	prompt := float64(api.EstimateTokens(st.bodyLen))
	type cand struct {
		t      target
		wait   float64
		cost   float64
		silent bool
	}
	cs := make([]cand, len(rt.targets))
	for i, t := range rt.targets {
		c := cand{t: t}
		c.wait, c.silent = t.s.state(kind, now, answer)
		if rt.goal == config.GoalCheapest {
			c.cost = (prompt*t.price.Prompt + answer*t.price.Completion) / 1000
		}
		cs[i] = c
	}
	slices.SortStableFunc(cs, func(a, b cand) int {
		if a.silent != b.silent {
			return boolOrder(b.silent, a.silent)
		}
		switch rt.goal {
		case config.GoalCheapest:
			if a.t.price.Known != b.t.price.Known {
				return boolOrder(a.t.price.Known, b.t.price.Known)
			}
			if c := cmp.Compare(a.cost, b.cost); c != 0 {
				return c
			}
		case config.GoalBest:
			if c := cmp.Compare(b.t.quality, a.t.quality); c != 0 {
				return c
			}
		}
		return cmp.Compare(a.wait, b.wait)
	})
	out := make([]target, len(cs))
	for i, c := range cs {
		out[i] = c.t
	}
	return out
}

// boolOrder sorts true before false.
func boolOrder(a, b bool) int {
	switch {
	case a == b:
		return 0
	case a:
		return -1
	default:
		return 1
	}
}
