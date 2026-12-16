package data

import (
	"context"
	"encoding/json"
	"github.com/fsnotify/fsnotify"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type Maintenance struct {
	once   sync.Once
	cancel context.CancelFunc
	done   chan struct{}
}

func (m *Maintenance) Close() error { m.once.Do(m.cancel); <-m.done; return nil }
func (i *Instance[K, T]) Maintain(ctx context.Context, selection SourceSelection) (*Maintenance, error) {
	if e := i.pipeline.catalog.check(); e != nil {
		return nil, e
	}
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	if e := validateSelection(selection); e != nil {
		return nil, e
	}
	selection = copyJSON(selection)
	if e := i.ensure(ctx); e != nil {
		return nil, e
	}
	var head SnapshotID
	if e := i.pipeline.catalog.options.Store.read(ctx, func(st *storeState) error { head = st.Instances[addressKey(i.address)].Head; return nil }); e != nil {
		return nil, e
	}
	interestPin, e := i.pipeline.catalog.addPin(ctx, head, i.pipeline.policy.Pins.LeaseDuration, "maintenance")
	if e != nil {
		return nil, e
	}
	admitted := false
	defer func() {
		if !admitted {
			_ = i.pipeline.catalog.dropPin(interestPin)
		}
	}()
	life, cancel := context.WithCancel(i.pipeline.catalog.ctx)
	m := &Maintenance{cancel: cancel, done: make(chan struct{})}
	key, e := i.typedKey()
	if e != nil {
		cancel()
		return nil, e
	}
	var watcher *fsnotify.Watcher
	paths := []string{}
	trees := []string{}
	seen := map[string]bool{}
	for _, input := range i.pipeline.spec.Inputs {
		if !input.Triggers.WatchFiles {
			continue
		}
		bindings, e := input.Sources(ctx, key, copyJSON(selection))
		if e != nil {
			cancel()
			return nil, e
		}
		for _, binding := range bindings {
			if source, ok := binding.Source.(interface {
				watchTargets(context.Context) ([]string, []string, error)
			}); ok {
				files, directories, err := source.watchTargets(ctx)
				if err != nil {
					cancel()
					return nil, err
				}
				for _, p := range files {
					p = filepath.Clean(p)
					if !seen[p] {
						seen[p] = true
						paths = append(paths, p)
					}
				}
				trees = append(trees, directories...)
			}
		}
	}
	addWatches := func() error {
		directories := map[string]bool{}
		addNearest := func(directory string) {
			for {
				if info, err := os.Stat(directory); err == nil && info.IsDir() {
					directories[directory] = true
					return
				}
				parent := filepath.Dir(directory)
				if parent == directory {
					return
				}
				directory = parent
			}
		}
		for _, p := range paths {
			addNearest(filepath.Dir(p))
		}
		for _, tree := range trees {
			addNearest(filepath.Clean(tree))
			err := filepath.Walk(tree, func(p string, info os.FileInfo, err error) error {
				if err != nil {
					return err
				}
				if info.IsDir() {
					directories[p] = true
				}
				return nil
			})
			if err != nil && !os.IsNotExist(err) {
				return err
			}
		}
		for _, directory := range sortedKeys(directories) {
			if err := watcher.Add(directory); err != nil {
				return err
			}
		}
		return nil
	}
	if len(paths)+len(trees) > 0 {
		watcher, e = fsnotify.NewWatcher()
		if e != nil {
			cancel()
			return nil, e
		}
		if e = addWatches(); e != nil {
			_ = watcher.Close()
			cancel()
			return nil, e
		}
	}
	started := i.pipeline.catalog.launch("maintenance:"+newID(), func() {
		defer close(m.done)
		defer i.pipeline.catalog.dropPin(interestPin)
		if len(i.pipeline.spec.Inputs) == 0 {
			<-life.Done()
			return
		}
		rewatch := func() {
			if watcher == nil {
				return
			}
			_ = addWatches()
		}
		if watcher != nil {
			defer watcher.Close()
		}
		ticker := time.NewTicker(25 * time.Millisecond)
		defer ticker.Stop()
		lastPoll := map[string]time.Time{}
		lastInterval := map[string]time.Time{}
		var lastUpstreamSignature string
		now := time.Now()
		for _, input := range i.pipeline.spec.Inputs {
			lastPoll[input.ID] = now
			lastInterval[input.ID] = now
		}
		var events <-chan fsnotify.Event
		var failures <-chan error
		if watcher != nil {
			events = watcher.Events
			failures = watcher.Errors
		}
		for {
			select {
			case <-life.Done():
				return
			case event, ok := <-events:
				if !ok {
					events = nil
					continue
				}
				if event.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Remove|fsnotify.Rename|fsnotify.Chmod) != 0 {
					rewatch()
					_ = i.trigger(life, selection, TriggerEvent{ID: newID(), Kind: SourceChange}, func(input Input[K, T]) bool { return input.Triggers.WatchFiles })
				}
			case failure, ok := <-failures:
				if !ok {
					failures = nil
					continue
				}
				if failure != nil {
					_ = i.watchFailure(life, selection, failure)
				}
			case now := <-ticker.C:
				for _, input := range i.pipeline.spec.Inputs {
					poll := input.Triggers.PollEvery
					if poll == 0 && input.Triggers.WatchFiles {
						poll = 30 * time.Second
					}
					if poll > 0 && now.Sub(lastPoll[input.ID]) >= poll {
						lastPoll[input.ID] = now
						id := input.ID
						_ = i.trigger(life, selection, TriggerEvent{ID: newID(), Kind: PollEvent}, func(candidate Input[K, T]) bool { return candidate.ID == id })
					}
					if interval := input.Triggers.Every; interval > 0 && now.Sub(lastInterval[input.ID]) >= interval {
						lastInterval[input.ID] = now
						id := input.ID
						_ = i.trigger(life, selection, TriggerEvent{ID: newID(), Kind: IntervalEvent}, func(candidate Input[K, T]) bool { return candidate.ID == id })
					}
				}
				// Upstream heads are durable, so cross-process publications are observable.
				signature := ""
				_ = i.pipeline.catalog.options.Store.read(life, func(st *storeState) error {
					instance := st.Instances[addressKey(i.address)]
					if instance == nil {
						return nil
					}
					head := instance.Heads[selectionKey(selection)]
					if head == "" && !explicitSelection(selection) {
						head = instance.Head
					}
					snapshot := st.Snapshots[head]
					if snapshot == nil {
						return nil
					}
					heads := []SnapshotID{}
					captured := []SnapshotID{}
					for _, binding := range snapshot.Info.Manifest.Bindings {
						if source := st.Sources[binding.Revision]; source.Upstream != nil {
							captured = append(captured, source.Upstream.ID)
							if upstream := st.Instances[addressKey(source.Upstream.Address)]; upstream != nil {
								head := upstream.Head
								if selected := source.Origin["pipeline_selection"]; selected != "" {
									head = upstream.Heads[selected]
									if head == "" && source.Origin["pipeline_selection_explicit"] != "true" {
										head = upstream.Head
									}
								}
								heads = append(heads, head)
							}
						}
					}
					if len(heads) > 0 {
						signature = digest(heads)
						if lastUpstreamSignature == "" {
							lastUpstreamSignature = digest(captured)
						}
					}
					return nil
				})
				if signature != "" && lastUpstreamSignature != "" && signature != lastUpstreamSignature {
					_ = i.trigger(life, selection, TriggerEvent{ID: newID(), Kind: UpstreamPublication}, func(Input[K, T]) bool { return true })
				}
				lastUpstreamSignature = signature
			}
		}
	})
	if !started {
		if watcher != nil {
			_ = watcher.Close()
		}
		cancel()
		close(m.done)
		return nil, ErrClosed
	}
	admitted = true
	return m, nil
}
func (i *Instance[K, T]) Notify(ctx context.Context, event TriggerEvent) error {
	if !validText(event.ID) || event.Kind == "" || len(event.Payload) > i.pipeline.limits.MaxSourceBytes {
		return ErrInvalidConfig
	}
	if len(event.Payload) > 0 && !json.Valid(event.Payload) {
		return ErrInvalidConfig
	}
	return i.trigger(ctx, nil, event, func(Input[K, T]) bool { return true })
}
func (i *Instance[K, T]) trigger(ctx context.Context, selection SourceSelection, event TriggerEvent, selectInput func(Input[K, T]) bool) error {
	ids := []string{}
	for _, input := range i.pipeline.spec.Inputs {
		if selectInput(input) {
			ids = append(ids, input.ID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	_, e := i.Refresh(ctx, RefreshOptions{Sources: selection, InputIDs: ids, RequestKey: "trigger:" + event.ID, event: &event})
	return e
}

func (i *Instance[K, T]) watchFailure(ctx context.Context, selection SourceSelection, failure error) error {
	if failure == nil {
		return nil
	}
	return i.trigger(ctx, selection, TriggerEvent{ID: newID(), Kind: SourceChange}, func(input Input[K, T]) bool { return input.Triggers.WatchFiles })
}
