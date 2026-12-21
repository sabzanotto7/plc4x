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
	codec := NewMessageCodec(transport, testPduSize, logger)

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

// dataTPDU wraps userData in a TPKT frame carrying one class 0 COTP data TPDU.
func dataTPDU(endOfTransmission bool, userData []byte) []byte {
	frameLength := 7 + len(userData)
	eot := byte(0x00)
	if endOfTransmission {
		eot = 0x80
	}
	return append([]byte{0x03, 0x00, byte(frameLength >> 8), byte(frameLength), 0x02, 0xf0, eot}, userData...)
}

// readWordReply is a Read Var ACK_DATA carrying the word 0x1234.
var readWordReply = []byte{0x32, 0x03, 0x00, 0x00, 0x00, 0x0a, 0x00, 0x02, 0x00, 0x06, 0x00, 0x00,
	0x04, 0x01, 0xff, 0x04, 0x00, 0x10, 0x12, 0x34}

// receiveAll calls Receive once per buffered frame, the way the receive worker does.
func receiveAll(t *testing.T, codec *MessageCodec, frames int) []readWriteModel.TPKTPacket {
	t.Helper()
	var messages []readWriteModel.TPKTPacket
	for range frames {
		message, err := codec.Receive(t.Context())
		require.NoError(t, err)
		if message != nil {
			messages = append(messages, message.(readWriteModel.TPKTPacket))
		}
	}
	return messages
}

func TestReceiveReassemblesAnS7MessageSplitAcrossDataTPDUs(t *testing.T) {
	codec, transportInstance := newTestCodec(t)
	// ISO 8073 lets a sender split one message over several data TPDUs; only the
	// last one carries the end-of-transmission mark. Here the word itself is split.
	transportInstance.FillReadBuffer(dataTPDU(false, readWordReply[:19]))
	transportInstance.FillReadBuffer(dataTPDU(true, readWordReply[19:]))

	messages := receiveAll(t, codec, 2)
	require.Len(t, messages, 1)
	message := messages[0].GetPayload().(readWriteModel.COTPPacketData).GetPayload()
	require.NotNil(t, message, "the reassembled S7 message must be decoded")
	items := message.GetPayload().(readWriteModel.S7PayloadReadVarResponse).GetItems()
	require.Len(t, items, 1)
	assert.Equal(t, []byte{0x12, 0x34}, items[0].GetData())
}

func TestReceiveWaitsForTheEndOfTransmissionMark(t *testing.T) {
	codec, transportInstance := newTestCodec(t)
	// The whole message is here, but the TPDU says more is to come.
	transportInstance.FillReadBuffer(dataTPDU(false, readWordReply))

	assert.Empty(t, receiveAll(t, codec, 1), "an unfinished message must not be decoded")
	assert.True(t, transportInstance.IsConnected())
}

func TestReceiveRefusesToReassembleMoreThanThePduSize(t *testing.T) {
	codec, transportInstance := newTestCodec(t)
	fragment := make([]byte, 200)
	transportInstance.FillReadBuffer(dataTPDU(false, fragment))
	transportInstance.FillReadBuffer(dataTPDU(false, fragment))

	message, err := codec.Receive(t.Context())
	require.NoError(t, err)
	require.Nil(t, message)
	message, err = codec.Receive(t.Context())
	assert.Nil(t, message)
	transportError, ok := transports.AsTransportError(err)
	require.True(t, ok, "a message beyond the offered PDU size must end the connection, got %v", err)
	assert.Equal(t, transports.TransportErrorFatal, transportError.Kind())
}
