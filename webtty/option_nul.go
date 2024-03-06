package webtty

import (
	"encoding/json"

	"github.com/pkg/errors"
)

// Option is an option for WebTTYMUL.
type OptionMUL func(*WebTTYMUL) error

// WithPermitWrite sets a WebTTYMUL to accept input from slaves.
func WithPermitWriteMUL() OptionMUL {
	return func(wt *WebTTYMUL) error {
		wt.permitWrite = true
		return nil
	}
}

// WithFixedColumns sets a fixed width to TTY master.
func WithFixedColumnsMUL(columns int) OptionMUL {
	return func(wt *WebTTYMUL) error {
		wt.columns = columns
		return nil
	}
}

// WithFixedRows sets a fixed height to TTY master.
func WithFixedRowsMUL(rows int) OptionMUL {
	return func(wt *WebTTYMUL) error {
		wt.rows = rows
		return nil
	}
}

// WithWindowTitle sets the default window title of the session
func WithWindowTitleMUL(windowTitle []byte) OptionMUL {
	return func(wt *WebTTYMUL) error {
		wt.windowTitle = windowTitle
		return nil
	}
}

// WithReconnect enables reconnection on the master side.
func WithReconnectMUL(timeInSeconds int) OptionMUL {
	return func(wt *WebTTYMUL) error {
		wt.reconnect = timeInSeconds
		return nil
	}
}

// WithMasterPreferences sets an optional configuration of master.
func WithMasterPreferencesMUL(preferences interface{}) OptionMUL {
	return func(wt *WebTTYMUL) error {
		prefs, err := json.Marshal(preferences)
		if err != nil {
			return errors.Wrapf(err, "failed to marshal preferences as JSON")
		}
		wt.masterPrefs = prefs
		return nil
	}
}
