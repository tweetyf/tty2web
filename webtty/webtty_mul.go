package webtty

import (
	"encoding/base64"
	"encoding/json"
	"log"
	"sync"

	"github.com/google/uuid"

	"github.com/pkg/errors"
)

// WebTTYMUL bridges a PTY slave and its PTY master.
// To support text-based streams and side channel commands such as
// terminal resizing, WebTTYMUL uses an original protocol.
type WebTTYMUL struct {
	// PTY Master, which probably a connection to browser
	masterConns map[uuid.UUID]*Master
	// PTY Slave
	slave Slave

	windowTitle []byte
	permitWrite bool
	columns     int
	rows        int
	reconnect   int // in seconds
	masterPrefs []byte

	bufferSize int
	errChan    chan error
	writeMutex sync.Mutex
}

// New creates a new instance of WebTTYMUL.
// masterConn is a connection to the PTY master,
// typically it's a websocket connection to a client.
// slave is a PTY slave such as a local command with a PTY.
func NewWebTTYMUL(slave Slave, options ...OptionMUL) (*WebTTYMUL, error) {
	wt := &WebTTYMUL{
		slave: slave,

		permitWrite: false,
		columns:     0,
		rows:        0,

		bufferSize: 1024,
	}

	for _, option := range options {
		option(wt)
	}
	wt.masterConns = map[uuid.UUID]*Master{}
	wt.errChan = make(chan error)
	return wt, nil
}

func (wt *WebTTYMUL) JoinMasterConn(cId uuid.UUID, masterConn Master) error {
	log.Printf("Joining new websocket ID:%v", cId)
	wt.masterConns[cId] = &masterConn
	err := wt.sendInitializeMessage()
	if err != nil {
		return errors.Wrapf(err, "failed to send initializing message")
	}

	errs := make(chan error)

	go func() {
		errs <- func() error {
			buffer := make([]byte, wt.bufferSize)
			for {
				n, err := masterConn.Read(buffer)
				if err != nil {
					log.Printf("tty JoinMasterConn ErrMasterClosed:", err)
					delete(wt.masterConns, cId)
					return ErrMasterClosed
				}

				err = wt.handleMasterReadEvent(buffer[:n])
				if err != nil {
					return err
				}
			}
		}()
	}()

	err = <-errs
	log.Printf("tty get joined master error: %v", err)

	return err
}

func (wt *WebTTYMUL) WsConnCount() int {
	return len(wt.masterConns)
}

func (wt *WebTTYMUL) GetSlave() *Slave {
	return &wt.slave
}

// Run starts the main process of the WebTTYMUL.
// This method blocks until the context is canceled.
// Note that the master and slave are left intact even
// after the context is canceled. Closing them is caller's
// responsibility.
// If the connection to one end gets closed, returns ErrSlaveClosed or ErrMasterClosed.
func (wt *WebTTYMUL) Run() {

	// Run slave(CMD)
	go func() {
		wt.errChan <- func() error {
			buffer := make([]byte, wt.bufferSize)
			for {
				n, err := wt.slave.Read(buffer)
				if err != nil {
					log.Printf("tty ErrSlaveClosed:%v", err)
					return ErrSlaveClosed
				}

				err = wt.handleSlaveReadEvent(buffer[:n])
				if err != nil {
					return err
				}
			}
		}()
		err := <-wt.errChan
		log.Printf("tty get slave error:%v", err)
	}()

}

func (wt *WebTTYMUL) sendInitializeMessage() error {
	err := wt.masterWrite(append([]byte{SetWindowTitle}, wt.windowTitle...))
	if err != nil {
		return errors.Wrapf(err, "failed to send window title")
	}

	if wt.reconnect > 0 {
		reconnect, _ := json.Marshal(wt.reconnect)
		err := wt.masterWrite(append([]byte{SetReconnect}, reconnect...))
		if err != nil {
			return errors.Wrapf(err, "failed to set reconnect")
		}
	}

	if wt.masterPrefs != nil {
		err := wt.masterWrite(append([]byte{SetPreferences}, wt.masterPrefs...))
		if err != nil {
			return errors.Wrapf(err, "failed to set preferences")
		}
	}

	return nil
}

func (wt *WebTTYMUL) handleSlaveReadEvent(data []byte) error {
	safeMessage := base64.StdEncoding.EncodeToString(data)
	err := wt.masterWrite(append([]byte{Output}, []byte(safeMessage)...))
	if err != nil {
		return errors.Wrapf(err, "failed to send message to master")
	}

	return nil
}

func (wt *WebTTYMUL) masterWrite(data []byte) error {
	wt.writeMutex.Lock()
	defer wt.writeMutex.Unlock()

	for _, masterConn := range wt.masterConns {
		_, err := (*masterConn).Write(data)
		if err != nil {
			log.Printf("webtty masterWrite error:%v", err)
			//return errors.Wrapf(err, "failed to write to master")
			// Safe to ignore error here.
		}
	}

	return nil
}

func (wt *WebTTYMUL) handleMasterReadEvent(data []byte) error {
	if len(data) == 0 {
		return errors.New("unexpected zero length read from master")
	}

	switch data[0] {
	case Input:
		if !wt.permitWrite {
			return nil
		}

		if len(data) <= 1 {
			return nil
		}

		_, err := wt.slave.Write(data[1:])
		if err != nil {
			return errors.Wrapf(err, "failed to write received data to slave")
		}

	case Ping:
		err := wt.masterWrite([]byte{Pong})
		if err != nil {
			return errors.Wrapf(err, "failed to return Pong message to master")
		}

	case ResizeTerminal:
		if wt.columns != 0 && wt.rows != 0 {
			break
		}

		if len(data) <= 1 {
			return errors.New("received malformed remote command for terminal resize: empty payload")
		}

		var args argResizeTerminal
		err := json.Unmarshal(data[1:], &args)
		if err != nil {
			return errors.Wrapf(err, "received malformed data for terminal resize")
		}
		rows := wt.rows
		if rows == 0 {
			rows = int(args.Rows)
		}

		columns := wt.columns
		if columns == 0 {
			columns = int(args.Columns)
		}

		wt.slave.ResizeTerminal(columns, rows)
	default:
		return errors.Errorf("unknown message type `%c`", data[0])
	}

	return nil
}
