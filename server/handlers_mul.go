package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/pkg/errors"

	"github.com/kost/tty2web/webtty"
)

func (server *Server) generateHandleWSMUL(ctx context.Context, cancel context.CancelFunc, counter *counter) http.HandlerFunc {
	once := new(int64)

	go func() {
		select {
		case <-counter.timer().C:
			cancel()
		case <-ctx.Done():
		}
	}()

	return func(w http.ResponseWriter, r *http.Request) {
		if server.options.Once {
			success := atomic.CompareAndSwapInt64(once, 0, 1)
			if !success {
				http.Error(w, "Server is shutting down", http.StatusServiceUnavailable)
				return
			}
		}

		num := counter.add(1)
		closeReason := "unknown reason"

		defer func() {
			num := counter.done()
			log.Printf(
				"Connection closed by %s: %s, connections: %d/%d",
				closeReason, r.RemoteAddr, num, server.options.MaxConnection,
			)

			if server.options.Once {
				cancel()
			}
		}()

		if int64(server.options.MaxConnection) != 0 {
			if num > server.options.MaxConnection {
				closeReason = "exceeding max number of connections"
				return
			}
		}

		log.Printf("New client connected: %s, connections: %d/%d", r.RemoteAddr, num, server.options.MaxConnection)

		if r.Method != "GET" {
			http.Error(w, "Method not allowed", 405)
			return
		}

		conn, err := server.upgrader.Upgrade(w, r, nil)
		if err != nil {
			closeReason = err.Error()
			return
		}
		defer conn.Close()

		err = server.processWSConnMUL(conn)

		switch err {
		case ctx.Err():
			closeReason = "cancelation"
		case webtty.ErrSlaveClosed:
			closeReason = server.factory.Name()
		case webtty.ErrMasterClosed:
			closeReason = "client"
		default:
			closeReason = fmt.Sprintf("an error: %s", err)
		}
	}
}

func (server *Server) processWSConnMUL(conn *websocket.Conn) error {
	typ, initLine, err := conn.ReadMessage()
	if err != nil {
		return errors.Wrapf(err, "failed to authenticate websocket connection")
	}
	if typ != websocket.TextMessage {
		return errors.New("failed to authenticate websocket connection: invalid message type")
	}

	var init InitMessage
	err = json.Unmarshal(initLine, &init)
	if err != nil {
		return errors.Wrapf(err, "failed to authenticate websocket connection")
	}
	if init.AuthToken != server.options.Credential {
		return errors.New("failed to authenticate websocket connection")
	}

	queryPath := "?"
	if server.options.PermitArguments && init.Arguments != "" {
		queryPath = init.Arguments
	}

	query, err := url.Parse(queryPath)
	if err != nil {
		return errors.Wrapf(err, "failed to parse arguments")
	}
	params := query.Query()
	var tty *webtty.WebTTYMUL
	var ok bool

	// Get Unique ID from request
	sid := params.Get("sid")
	var sID = uuid.New()
	if sid != "" {
		sID = uuid.MustParse(sid)
	}

	// Generate a new connection ID
	cID := uuid.New()

	if tty, ok = g_ttys[sID]; ok {
		err = tty.JoinMasterConn(cID, &wsWrapper{conn})
	} else {
		var slave Slave
		slave, err = server.factory.New(params)
		if err != nil {
			return errors.Wrapf(err, "failed to create backend")
		}
		if tty, err = server.newWebTTY(cID, slave); err != nil {
			return err
		}
		g_ttys[sID] = tty
		go tty.Run()
		go server.maintainWebsockets(sID, tty, &slave)
		err = tty.JoinMasterConn(cID, &wsWrapper{conn})
	}

	return err
}

var g_ttys map[uuid.UUID]*webtty.WebTTYMUL = map[uuid.UUID]*webtty.WebTTYMUL{}

func (server *Server) maintainWebsockets(sID uuid.UUID, tty *webtty.WebTTYMUL, slave *Slave) {
	ticker := time.NewTicker(500 * time.Millisecond)
	done := make(chan bool)
	defer ticker.Stop()

	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			// Check connection number in this tty console,
			if tty.WsConnCount() == 0 {
				// remove empty console
				(*slave).Close()
				// close slave as well
				done <- true
				delete(g_ttys, sID)
			}

		}
	}

}

func (server *Server) newWebTTY(cID uuid.UUID, slave Slave) (*webtty.WebTTYMUL, error) {

	var err error
	var tty *webtty.WebTTYMUL

	titleVars := server.titleVariables(
		[]string{"server", "master", "slave"},
		map[string]map[string]interface{}{
			"server": server.options.TitleVariables,
			"master": map[string]interface{}{
				"cID": cID.String(),
			},
			"slave": slave.WindowTitleVariables(),
		},
	)

	titleBuf := new(bytes.Buffer)
	err = server.titleTemplate.Execute(titleBuf, titleVars)
	if err != nil {
		return tty, errors.Wrapf(err, "failed to fill window title template")
	}

	opts := []webtty.OptionMUL{
		webtty.WithWindowTitleMUL(titleBuf.Bytes()),
	}
	if server.options.PermitWrite {
		opts = append(opts, webtty.WithPermitWriteMUL())
	}
	if server.options.EnableReconnect {
		opts = append(opts, webtty.WithReconnectMUL(server.options.ReconnectTime))
	}
	if server.options.Width > 0 {
		opts = append(opts, webtty.WithFixedColumnsMUL(server.options.Width))
	}
	if server.options.Height > 0 {
		opts = append(opts, webtty.WithFixedRowsMUL(server.options.Height))
	}
	if server.options.Preferences == nil {
		server.options.Preferences = &HtermPrefernces{}
	}
	server.options.Preferences.EnableWebGL = server.options.EnableWebGL
	opts = append(opts, webtty.WithMasterPreferencesMUL(server.options.Preferences))

	tty, err = webtty.NewWebTTYMUL(slave, opts...)
	if err != nil {
		return tty, errors.Wrapf(err, "failed to create webtty")
	}
	return tty, nil
}
