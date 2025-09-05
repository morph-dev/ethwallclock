package ethwallclock

import (
	"errors"
	"time"
)

type ForkSchedule struct {
	// The epoch at which this schedule becomes active
	Epoch        uint64
	SlotDuration time.Duration
	startTime    time.Time
	endTime      *time.Time
}

func (s *ForkSchedule) Contains(t time.Time) bool {
	if t.Before(s.startTime) {
		return false
	}

	return s.endTime == nil || t.Before(*s.endTime)
}

func (s *ForkSchedule) EpochFromTime(slotsPerEpoch uint64, t time.Time) (Epoch, error) {
	if !s.Contains(t) {
		return Epoch{}, errors.New("ForkSchedule doesn't contain time")
	}
	epochDuration := s.SlotDuration * time.Duration(slotsPerEpoch)

	timeInFork := t.Sub(s.startTime)
	epochInFork := uint64(timeInFork / epochDuration)
	epoch := s.Epoch + epochInFork

	start := s.startTime.Add(timeInFork.Truncate(epochDuration))
	end := start.Add(epochDuration)

	return NewEpoch(epoch, start, end), nil
}

func (s *ForkSchedule) SlotFromTime(slotsPerEpoch uint64, t time.Time) (Slot, error) {
	if !s.Contains(t) {
		return Slot{}, errors.New("ForkSchedule doesn't contain time")
	}

	timeInFork := t.Sub(s.startTime)
	slotInFork := uint64(timeInFork / s.SlotDuration)
	slot := s.Epoch*slotsPerEpoch + slotInFork

	start := s.startTime.Add(timeInFork.Truncate(s.SlotDuration))
	end := start.Add(s.SlotDuration)

	return NewSlot(slot, start, end), nil
}

type Schedule struct {
	slotsPerEpoch uint64
	forks         []ForkSchedule
}

func NewSimpleSchedule(genesis time.Time, slotsPerEpoch uint64, slotDuration time.Duration) Schedule {
	return NewSchedule(genesis, slotsPerEpoch, ForkSchedule{
		Epoch:        0,
		SlotDuration: slotDuration,
	})
}

func NewSchedule(genesis time.Time, slotsPerEpoch uint64, forks ...ForkSchedule) Schedule {
	if len(forks) == 0 {
		panic("No fork schedule")
	}
	if forks[0].Epoch != 0 {
		panic("First fork schedule must start at epoch 0")
	}
	forks[0].startTime = genesis
	for i := 1; i < len(forks); i++ {
		if forks[i-1].Epoch >= forks[i].Epoch {
			panic("Fork schedule is not in order")
		}
		previousForkSlots := slotsPerEpoch * (forks[i].Epoch - forks[i-1].Epoch)
		previousForkDuration := forks[i-1].SlotDuration * time.Duration(previousForkSlots)
		forks[i].startTime = forks[i-1].startTime.Add(previousForkDuration)
		forks[i-1].endTime = &forks[i].startTime
	}
	forks[len(forks)-1].endTime = nil

	return Schedule{
		slotsPerEpoch: slotsPerEpoch,
		forks:         forks,
	}
}

func (s *Schedule) Genesis() time.Time {
	return s.forks[0].startTime
}

func (s *Schedule) CurrentEpoch() (Epoch, error) {
	return s.EpochFromTime(time.Now())
}

func (s *Schedule) EpochFromTime(t time.Time) (Epoch, error) {
	if t.Before(s.Genesis()) {
		return Epoch{}, errors.New("time is earlier than genesis")
	}

	for _, fork := range s.forks {
		if fork.Contains(t) {
			return fork.EpochFromTime(s.slotsPerEpoch, t)
		}
	}
	panic("Unreachable, time must be either before genesis or belong to one of the forks")
}

func (s *Schedule) CurrentSlot() (Slot, error) {
	return s.SlotFromTime(time.Now())
}

func (s *Schedule) SlotFromTime(t time.Time) (Slot, error) {
	if t.Before(s.Genesis()) {
		return Slot{}, errors.New("time is earlier than genesis")
	}

	for _, fork := range s.forks {
		if fork.Contains(t) {
			return fork.SlotFromTime(s.slotsPerEpoch, t)
		}
	}
	panic("Unreachable, time must be either before genesis or belong to one of the forks")
}
