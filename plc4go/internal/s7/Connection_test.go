/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package s7

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/url"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	readWriteModel "github.com/apache/plc4x/plc4go/protocols/s7/readwrite/model"
	"github.com/apache/plc4x/plc4go/spi/options"
	"github.com/apache/plc4x/plc4go/spi/transports"
	"github.com/apache/plc4x/plc4go/spi/transports/tcp"
)

// fakePlc answers each TPKT frame it reads with the next of replies; a nil reply is no answer.
// It closes its socket after the last reply when closeAfterwards is set, and otherwise reports
// whether the client closed the socket.
func fakePlc(t *testing.T, closeAfterwards bool, replies ...[]byte) (*net.TCPAddr, <-chan bool) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	clientClosed := make(chan bool, 1)
	go func() {
		closed := false
		// Report on every path, so a test waiting for the report never hangs.
		defer func() { clientClosed <- closed }()
		peer, err := listener.Accept()
		if err != nil {
			return
		}
		defer func() { _ = peer.Close() }()
		for _, reply := range replies {
			header := make([]byte, 4)
			if _, err := io.ReadFull(peer, header); err != nil {
				return
			}
			if _, err := io.ReadFull(peer, make([]byte, int(binary.BigEndian.Uint16(header[2:]))-4)); err != nil {
				return
			}
			if _, err := peer.Write(reply); err != nil {
				return
			}
		}
		if closeAfterwards {
			return
		}
		_ = peer.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, err = peer.Read(make([]byte, 1))
		closed = errors.Is(err, io.EOF)
	}()
	return listener.Addr().(*net.TCPAddr), clientClosed
}

func TestConnectEndsAFailedSetupAndReleasesTheSocket(t *testing.T) {
	disconnectRequest := []byte{0x03, 0x00, 0x00, 0x0b, 0x06, 0x80, 0x00, 0x00, 0x00, 0x01, 0x00}
	connectionConfirm, err := readWriteModel.NewTPKTPacket(readWriteModel.NewCOTPPacketConnectionResponse(
		[]readWriteModel.COTPParameter{readWriteModel.NewCOTPParameterTpduSize(readWriteModel.COTPTpduSize_SIZE_1024)},
		nil, 0x0001, 0x0001, readWriteModel.COTPProtocolClass_CLASS_0)).Serialize()
	require.NoError(t, err)
	const timeout = 2 * time.Second
	for name, setup := range map[string]struct {
		closeAfterwards bool
		replies         [][]byte
		err             string
		// within is how long Connect may take; a refusal must not wait for the timeout.
		within time.Duration
		// cancelAfter cancels a connect context that has no deadline.
		cancelAfter time.Duration
	}{
		"refused connection":                {replies: [][]byte{disconnectRequest}, err: "refused the connection", within: timeout / 2},
		"refused connection, socket closed": {closeAfterwards: true, replies: [][]byte{disconnectRequest}, err: "refused the connection", within: timeout / 2},
		"refused setup communication":       {replies: [][]byte{connectionConfirm, disconnectRequest}, err: "refused the connection", within: timeout / 2},
		"no answer":                         {replies: [][]byte{nil}, err: "COTP Connection Request", within: timeout + 2*time.Second},
		"no answer, connect cancelled":      {replies: [][]byte{nil}, cancelAfter: timeout / 4, err: "context canceled", within: timeout},
	} {
		t.Run(name, func(t *testing.T) {
			address, clientClosed := fakePlc(t, setup.closeAfterwards, setup.replies...)
			logger := options.WithCustomLogger(zerolog.Nop())
			driver := NewDriver(logger)
			t.Cleanup(func() { _ = driver.Close() })
			ctx, cancel := context.WithTimeout(t.Context(), timeout)
			if setup.cancelAfter > 0 {
				ctx, cancel = context.WithCancel(t.Context())
				time.AfterFunc(setup.cancelAfter, cancel)
			}
			t.Cleanup(cancel)
			started := time.Now()
			result := make(chan error, 1)
			go func() {
				connection, err := driver.GetConnection(ctx, url.URL{Scheme: "tcp", Host: address.String()},
					map[string]transports.Transport{"tcp": tcp.NewTransport(logger)}, map[string][]string{})
				if connection != nil {
					_ = connection.Close()
				}
				result <- err
			}()
			select {
			case err := <-result:
				assert.ErrorContains(t, err, setup.err)
				assert.Less(t, time.Since(started), setup.within)
			case <-time.After(timeout + 3*time.Second):
				t.Fatalf("Connect had not returned %s after it started", time.Since(started))
			}
			if !setup.closeAfterwards {
				assert.True(t, <-clientClosed, "the failed connection must release its socket")
			}
		})
	}
}
