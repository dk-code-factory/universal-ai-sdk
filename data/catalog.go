package data

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	agents "github.com/dkropachev/universal-ai-sdk"
	"sort"
	"sync"
	"time"
)

type definition interface {
	dispatch(*storeState) []func()
	retention() RetentionPolicy
	snapshotRank(SnapshotInfo) float64
	matchesRanking(storedDefinition) bool
	lastBudgetOrder() snapshotOrderPlan
}
type Catalog struct {
	mu          sync.Mutex
	options     Options
	limits      Limits
	definitions map[string]definition
	profiles    map[string]agents.AgentConfig
	team        *agents.Orchestrator
	ctx         context.Context
	cancel      context.CancelFunc
	started     bool
	closed      bool
	owner       string
	wg          sync.WaitGroup
	done        chan struct{}
	closeErr    error
	active      map[string]bool
	pins        map[string]time.Duration
}

func New(options Options) (*Catalog, error) {
	if options.Store == nil || !validText(options.Namespace) || len(options.Agents.Agents) != 0 {
		return nil, ErrInvalidConfig
	}
	limits, e := mergeLimits(defaultLimits(), options.Limits)
	if e != nil {
		return nil, e
	}
	if e = options.Store.read(context.Background(), func(*storeState) error { return nil }); e != nil {
		return nil, e
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Catalog{options: options, limits: limits, definitions: map[string]definition{}, profiles: map[string]agents.AgentConfig{}, ctx: ctx, cancel: cancel, owner: newID(), done: make(chan struct{}), active: map[string]bool{}, pins: map[string]time.Duration{}}, nil
}
func (c *Catalog) Start(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrClosed
	}
	if c.started {
		return nil
	}
	if e := ctx.Err(); e != nil {
		return e
	}
	if len(c.profiles) > 0 {
		o := c.options.Agents
		o.Agents = c.profiles
		team, e := agents.New(o)
		if e != nil {
			return fmt.Errorf("%w: managed workers: %v", ErrInvalidConfig, e)
		}
		c.team = team
	}
	c.started = true
	c.wg.Add(1)
	go c.loop()
	return nil
}
func (c *Catalog) check() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.checkLocked()
}
func (c *Catalog) checkLocked() error {
	if c.closed {
		return ErrClosed
	}
	if !c.started {
		return fmt.Errorf("%w: catalog must be started", ErrInvalidConfig)
	}
	return nil
}

// Admission commits are serialized with shutdown after user callbacks finish.
func (c *Catalog) admit(ctx context.Context, update func(*storeState) error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkLocked(); err != nil {
		return err
	}
	return c.options.Store.update(ctx, update)
}
func (c *Catalog) launch(key string, work func()) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || !c.started || c.active[key] {
		return false
	}
	c.active[key] = true
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		defer func() { c.mu.Lock(); delete(c.active, key); c.mu.Unlock() }()
		work()
	}()
	return true
}
func (c *Catalog) loop() {
	defer c.wg.Done()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	renewEvery := 20 * time.Second
	for _, d := range c.definitions {
		if interval := d.retention().Pins.RenewEvery; interval < renewEvery {
			renewEvery = interval
		}
	}
	renew := time.NewTicker(renewEvery)
	defer renew.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-renew.C:
			c.renew()
		case <-ticker.C:
			c.dispatch()
		}
	}
}
func (c *Catalog) dispatch() {
	c.mu.Lock()
	defs := make([]definition, 0, len(c.definitions))
	for _, d := range c.definitions {
		defs = append(defs, d)
	}
	c.mu.Unlock()
	var jobs []func()
	_ = c.options.Store.read(c.ctx, func(st *storeState) error {
		for _, d := range defs {
			jobs = append(jobs, d.dispatch(st)...)
		}
		return nil
	})
	for _, job := range jobs {
		job()
	}
}
func (c *Catalog) renew() {
	c.mu.Lock()
	pins := make(map[string]time.Duration, len(c.pins))
	for id, duration := range c.pins {
		pins[id] = duration
	}
	active := make(map[string]bool, len(c.active))
	for key, running := range c.active {
		active[key] = running
	}
	c.mu.Unlock()

	// Renewal closures update internal metadata under the store lock. Recheck
	// ownership and expiry when each transaction actually holds that lock.
	updates := []func(*storeState, time.Time){}
	for id, duration := range pins {
		updates = append(updates, func(st *storeState, now time.Time) {
			if pin, ok := st.Pins[id]; ok && pin.Owner == c.owner && pin.Expires.After(now) {
				pin.Expires = now.Add(duration)
				st.Pins[id] = pin
			}
		})
	}
	if err := c.options.Store.read(c.ctx, func(st *storeState) error {
		for id, proposal := range st.Proposals {
			if proposal.Owner != c.owner || proposal.State.Status != Reviewing {
				continue
			}
			updates = append(updates, func(st *storeState, now time.Time) {
				p := st.Proposals[id]
				if p == nil || p.Owner != c.owner || p.State.Status != Reviewing {
					return
				}
				if !p.Lease.After(now) {
					p.State.Status, p.State.FailureCode = Interrupted, "worker_lease_expired"
					p.State.UpdatedAt = now
					p.Fence++
				} else if active["proposal:"+string(id)] {
					p.Lease = now.Add(60 * time.Second)
				}
			})
		}
		for id, run := range st.Runs {
			if run.Owner != c.owner || run.Outcome.Status != RunRunning {
				continue
			}
			updates = append(updates, func(st *storeState, now time.Time) {
				r := st.Runs[id]
				if r == nil || r.Owner != c.owner || r.Outcome.Status != RunRunning {
					return
				}
				if !r.Lease.After(now) {
					r.Outcome.Status, r.Outcome.FailureCode = RunInterrupted, "worker_lease_expired"
					r.UpdatedAt = now
					r.Fence++
				} else if active["run:"+string(id)] {
					r.Lease = now.Add(60 * time.Second)
				}
			})
		}
		return nil
	}); err != nil {
		return
	}
	var apply func([]func(*storeState, time.Time))
	apply = func(group []func(*storeState, time.Time)) {
		if len(group) == 0 {
			return
		}
		err := c.options.Store.update(c.ctx, func(st *storeState) error {
			now := time.Now()
			for _, update := range group {
				update(st, now)
			}
			return nil
		})
		// A rejected mutation has no effect. Split only a conclusive capacity error;
		// uncertain commits must not be retried through a replacement transaction.
		if errors.Is(err, ErrLimit) && len(group) > 1 {
			middle := len(group) / 2
			apply(group[:middle])
			apply(group[middle:])
		}
	}
	apply(updates)
}

func (c *Catalog) Close() error {
	c.mu.Lock()
	if c.closed {
		done := c.done
		c.mu.Unlock()
		<-done
		return c.closeErr
	}
	c.closed = true
	c.cancel()
	team := c.team
	c.mu.Unlock()
	if team != nil {
		c.closeErr = team.Close()
	}
	c.wg.Wait()
	orders := map[string]snapshotOrderPlan{}
	for id, definition := range c.definitions {
		orders[id] = definition.lastBudgetOrder()
	}
	finalize := func(compact bool) error {
		return c.options.Store.update(context.Background(), func(st *storeState) error {
			for id, pin := range st.Pins {
				if pin.Owner == c.owner {
					delete(st.Pins, id)
				}
			}
			for id, p := range st.Proposals {
				if p.Owner == c.owner && (p.State.Status == Reviewing || p.State.Status == Queued) {
					max := st.Definitions[definitionKey(p.Address.Namespace, p.Address.PipelineID)].Retention.Budget.MaxBytes
					if err := retainProposalOutcome(st, id, Interrupted, p.State.Decision, "catalog_closed", max, compact, orders[p.Address.PipelineID].order(st, p.Address)); err != nil {
						return err
					}
				}
			}
			for _, r := range st.Runs {
				if r.Owner == c.owner && (r.Outcome.Status == RunRunning || r.Outcome.Status == RunQueued) {
					r.Outcome.Status = RunInterrupted
					r.Outcome.FailureCode = "catalog_closed"
					r.UpdatedAt = time.Now()
				}
			}
			return nil
		})
	}
	e := finalize(false)
	if errors.Is(e, ErrLimit) {
		e = finalize(true)
	}
	if c.closeErr == nil {
		c.closeErr = e
	}
	close(c.done)
	return c.closeErr
}
func (c *Catalog) emit(e Event) {
	if f := c.options.OnEvent; f != nil {
		e.Timestamp = time.Now().UTC()
		f(e)
	}
}
func (c *Catalog) addPin(ctx context.Context, snapshot SnapshotID, duration time.Duration, name string) (string, error) {
	id := newID()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return "", ErrClosed
	}
	e := c.options.Store.update(ctx, func(st *storeState) error {
		if st.Snapshots[snapshot] == nil {
			return ErrNotFound
		}
		st.Pins[id] = storedPin{Snapshot: snapshot, Owner: c.owner, Expires: time.Now().Add(duration), Name: name}
		return nil
	})
	if e != nil {
		return "", e
	}
	c.pins[id] = duration
	return id, nil
}
func (c *Catalog) dropPin(id string) error {
	c.mu.Lock()
	delete(c.pins, id)
	c.mu.Unlock()
	return c.options.Store.update(context.Background(), func(st *storeState) error { delete(st.Pins, id); return nil })
}
func (c *Catalog) List(ctx context.Context, q InstanceQuery) (Page[InstanceInfo], error) {
	out := Page[InstanceInfo]{Items: []InstanceInfo{}}
	if e := c.check(); e != nil {
		return out, e
	}
	scope, e := normalizeScope(q.Scope)
	if e != nil {
		return out, e
	}
	limit := q.Limit
	if limit == 0 {
		limit = c.limits.MaxPageSize
	}
	if limit < 1 || limit > c.limits.MaxPageSize {
		return out, ErrLimit
	}
	after := ""
	if q.Cursor != "" {
		b, e := base64.RawURLEncoding.DecodeString(q.Cursor)
		if e != nil {
			return out, ErrInvalidKey
		}
		var cursor struct {
			Query string
			After string
		}
		if json.Unmarshal(b, &cursor) != nil || cursor.Query != digest([]any{q.PipelineID, scope, limit}) {
			return out, ErrInvalidKey
		}
		after = cursor.After
	}
	e = c.options.Store.read(ctx, func(st *storeState) error {
		keys := []string{}
		for key, i := range st.Instances {
			if i.Address.Namespace == c.options.Namespace && (q.PipelineID == "" || i.Address.PipelineID == q.PipelineID) && key > after {
				keys = append(keys, key)
			}
		}
		sort.Strings(keys)
		for _, key := range keys {
			i := st.Instances[key]
			d := st.Definitions[definitionKey(i.Address.Namespace, i.Address.PipelineID)]
			if !scopeAllows(scope, d.Scope) {
				continue
			}
			info := InstanceInfo{Address: i.Address, Scope: copyJSON(d.Scope), PipelineName: d.Name, Description: d.Description}
			seen := map[SnapshotID]bool{}
			for _, id := range append([]SnapshotID{i.Head}, mapValues(i.Heads)...) {
				if seen[id] {
					continue
				}
				seen[id] = true
				if s := st.Snapshots[id]; s != nil {
					info.CurrentSnapshots = append(info.CurrentSnapshots, copyJSON(s.Info))
				}
			}
			if len(out.Items) == limit {
				b, _ := json.Marshal(struct {
					Query string
					After string
				}{digest([]any{q.PipelineID, scope, limit}), lastInstanceKey(out.Items)})
				out.NextCursor = base64.RawURLEncoding.EncodeToString(b)
				break
			}
			out.Items = append(out.Items, info)
		}
		return nil
	})
	return out, e
}
func lastInstanceKey(items []InstanceInfo) string { return addressKey(items[len(items)-1].Address) }
func mapValues(m map[string]SnapshotID) []SnapshotID {
	keys := []string{}
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	v := []SnapshotID{}
	for _, k := range keys {
		v = append(v, m[k])
	}
	return v
}
