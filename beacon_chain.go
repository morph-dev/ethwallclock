package ethwallclock

import (
	"sync"
	"time"
)

type EthereumBeaconChain struct {
	schedule *Schedule

	mu                    sync.RWMutex
	epochChangedCallbacks []func(current Epoch)
	slotChangedCallbacks  []func(current Slot)

	slotCh  chan struct{}
	epochCh chan struct{}
	stopCh  chan struct{}
	stopped bool
}

func NewEthereumBeaconChain(genesis time.Time, slotDuration time.Duration, slotsPerEpoch uint64) *EthereumBeaconChain {
	return NewEthereumBeaconChainWithSchedule(NewSimpleSchedule(genesis, slotsPerEpoch, slotDuration))
}

func NewEthereumBeaconChainWithSchedule(
	schedule Schedule,
) *EthereumBeaconChain {
	e := &EthereumBeaconChain{
		schedule: &schedule,

		epochChangedCallbacks: []func(current Epoch){},
		slotChangedCallbacks:  []func(current Slot){},

		slotCh:  make(chan struct{}),
		epochCh: make(chan struct{}),
		stopCh:  make(chan struct{}),
		stopped: false,
	}

	go func() {
		time.Sleep(time.Until(e.schedule.Genesis()))

		slot, err := e.schedule.CurrentSlot()
		if err != nil {
			panic(err)
		}

		for {
			select {
			case <-e.slotCh:
				return
			case <-e.stopCh:
				return
			default:
				time.Sleep(time.Until(slot.TimeWindow().End()))

				slot, err = e.schedule.CurrentSlot()
				if err != nil {
					panic(err)
				}

				// Take a read lock and copy the callbacks.
				e.mu.RLock()

				if e.stopped {
					e.mu.RUnlock()
					return
				}

				callbacks := make([]func(current Slot), len(e.slotChangedCallbacks))
				copy(callbacks, e.slotChangedCallbacks)
				e.mu.RUnlock()

				// Execute callbacks from our copy.
				for _, callback := range callbacks {
					go callback(slot)
				}
			}
		}
	}()

	go func() {
		time.Sleep(time.Until(e.schedule.Genesis()))

		epoch, err := e.schedule.CurrentEpoch()
		if err != nil {
			panic(err)
		}

		for {
			select {
			case <-e.epochCh:
				return
			case <-e.stopCh:
				return
			default:
				time.Sleep(time.Until(epoch.TimeWindow().End()))

				epoch, err = e.schedule.CurrentEpoch()
				if err != nil {
					panic(err)
				}

				// Take a read lock and copy the callbacks.
				e.mu.RLock()

				if e.stopped {
					e.mu.RUnlock()
					return
				}

				callbacks := make([]func(current Epoch), len(e.epochChangedCallbacks))
				copy(callbacks, e.epochChangedCallbacks)
				e.mu.RUnlock()

				// Execute callbacks from our copy.
				for _, callback := range callbacks {
					go callback(epoch)
				}
			}
		}
	}()

	return e
}

func (e *EthereumBeaconChain) Now() (Slot, Epoch, error) {
	slot, err := e.schedule.CurrentSlot()
	if err != nil {
		return Slot{}, Epoch{}, err
	}

	epoch, err := e.schedule.CurrentEpoch()
	if err != nil {
		return Slot{}, Epoch{}, err
	}

	return slot, epoch, nil
}

func (e *EthereumBeaconChain) FromTime(t time.Time) (Slot, Epoch, error) {
	slot, err := e.schedule.SlotFromTime(t)
	if err != nil {
		return Slot{}, Epoch{}, err
	}

	epoch, err := e.schedule.EpochFromTime(t)
	if err != nil {
		return Slot{}, Epoch{}, err
	}

	return slot, epoch, nil
}

func (e *EthereumBeaconChain) Schedule() *Schedule {
	return e.schedule
}

func (e *EthereumBeaconChain) OnEpochChanged(callback func(current Epoch)) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.stopped {
		return
	}

	e.epochChangedCallbacks = append(e.epochChangedCallbacks, callback)
}

func (e *EthereumBeaconChain) OnSlotChanged(callback func(current Slot)) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.stopped {
		return
	}

	e.slotChangedCallbacks = append(e.slotChangedCallbacks, callback)
}

func (e *EthereumBeaconChain) Stop() {
	e.mu.Lock()

	if e.stopped {
		e.mu.Unlock()

		return
	}

	e.stopped = true
	e.mu.Unlock()

	close(e.stopCh)

	// Send a signal to the other channels, but don't close them yet
	// to avoid "send on closed channel" panics from any other goroutines.
	select {
	case e.slotCh <- struct{}{}:
	default:
	}

	select {
	case e.epochCh <- struct{}{}:
	default:
	}

	// Small delay to allow goroutines to exit
	time.Sleep(100 * time.Millisecond)

	// Now safe to close
	close(e.slotCh)
	close(e.epochCh)
}
