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
	"net"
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

func TestReceiveWaitsForTheRestOfASplitFrame(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	logger := options.WithCustomLogger(zerolog.Nop())
	transport := tcp.NewTcpTransportInstance(listener.Addr().(*net.TCPAddr), 0, tcp.NewTransport(), logger)
	require.NoError(t, transport.Connect(t.Context()))
	t.Cleanup(func() { _ = transport.Close() })
	peer, err := listener.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { _ = peer.Close() })
	codec := newTcpTestCodec(transport, logger)

	// A Read Var ACK_DATA with one word. TCP may deliver it in pieces, here
	// with a cut inside the S7 header after the TPKT header has arrived.
	frame := []byte{0x03, 0x00, 0x00, 0x1b, 0x02, 0xf0, 0x80,
		0x32, 0x03, 0x00, 0x00, 0x00, 0x0a, 0x00, 0x02, 0x00, 0x06, 0x00, 0x00,
		0x04, 0x01, 0xff, 0x04, 0x00, 0x10, 0x12, 0x34}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	_, err = peer.Write(frame[:10])
	require.NoError(t, err)
	// Buffer the first piece on the client side before the rest is on the wire.
	_, err = transport.PeekReadableBytes(ctx, 10)
	require.NoError(t, err)
	_, err = peer.Write(frame[10:])
	require.NoError(t, err)

	reply, err := codec.Receive(ctx)
	require.NoError(t, err)
	require.NotNil(t, reply, "the rest of the frame was never read")
	wire, err := reply.(readWriteModel.TPKTPacket).Serialize()
	require.NoError(t, err)
	require.Equal(t, frame, wire)
}

func TestReceiveRefusesAFrameLongerThanTheTpduSizeAtItsHeader(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	logger := options.WithCustomLogger(zerolog.Nop())
	transport := tcp.NewTcpTransportInstance(listener.Addr().(*net.TCPAddr), 0, tcp.NewTransport(), logger)
	require.NoError(t, transport.Connect(t.Context()))
	t.Cleanup(func() { _ = transport.Close() })
	peer, err := listener.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { _ = peer.Close() })
	codec := newTcpTestCodec(transport, logger)

	// A TPKT header announcing 65535 bytes, far more than the 1024-byte TPDUs the
	// connection asked for, followed by the start of a data TPDU.
	_, err = peer.Write([]byte{0x03, 0x00, 0xff, 0xff, 0x02, 0xf0, 0x80})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	_, err = transport.PeekReadableBytes(ctx, 7)
	require.NoError(t, err)

	started := time.Now()
	message, err := codec.Receive(ctx)
	assert.Nil(t, message)
	transportError, ok := transports.AsTransportError(err)
	require.True(t, ok, "an oversized frame must end the connection, got %v after %s", err, time.Since(started))
	assert.Equal(t, transports.TransportErrorFatal, transportError.Kind())
	assert.Less(t, time.Since(started), 500*time.Millisecond, "the body of an oversized frame must not be waited for")
}

// newTcpTestCodec builds the codec of a connection that asks for 1024-byte TPDUs.
func newTcpTestCodec(transport transports.TransportInstance, _options ...options.WithOption) *MessageCodec {
	return NewMessageCodec(transport, readWriteModel.COTPTpduSize_SIZE_1024, _options...)
}

func TestReceiveAcceptsAFrameOfExactlyOneTpdu(t *testing.T) {
	for _, tpduSize := range []readWriteModel.COTPTpduSize{readWriteModel.COTPTpduSize_SIZE_1024, readWriteModel.COTPTpduSize(0)} {
		limit := 4 + int(maxTpduSize(tpduSize))
		for _, frameLength := range []int{limit, limit + 1} {
			_, transportInstance := newTestCodec(t)
			codec := NewMessageCodec(transportInstance, tpduSize, options.WithCustomLogger(zerolog.Nop()))
			frame := make([]byte, frameLength)
			copy(frame, []byte{0x03, 0x00, byte(frameLength >> 8), byte(frameLength), 0x02, 0xf0, 0x80})
			transportInstance.FillReadBuffer(frame)

			_, err := codec.Receive(t.Context())
			if frameLength == limit {
				// The frame is no S7 message and is dropped, but it does not end the connection.
				assert.NoError(t, err, "TPDU size code %d, frame of %d bytes", tpduSize, frameLength)
			} else {
				assert.Error(t, err, "TPDU size code %d, frame of %d bytes", tpduSize, frameLength)
			}
		}
	}
}
