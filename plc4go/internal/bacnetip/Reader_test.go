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

package bacnetip

import (
	"context"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	apiModel "github.com/apache/plc4x/plc4go/pkg/api/model"
	apiValues "github.com/apache/plc4x/plc4go/pkg/api/values"
	readWriteModel "github.com/apache/plc4x/plc4go/protocols/bacnetip/readwrite/model"
	spiModel "github.com/apache/plc4x/plc4go/spi/model"
	spiValues "github.com/apache/plc4x/plc4go/spi/values"
)

// newTestReader returns a Reader that does no I/O — all tests here exercise the
// pure response-decoding path against synthetic APDUs.
func newTestReader(t *testing.T) *Reader {
	t.Helper()
	return &Reader{
		invokeIdGenerator: &InvokeIdGenerator{},
		driverContext:     NewDriverContext(createDefaultConfiguration()),
		log:               zerolog.Nop(),
	}
}

// readRequestForAddress builds a one-tag PlcReadRequest from a tag address, for
// decoding a ReadProperty ack, which has to answer the requested object and property.
func readRequestForAddress(t *testing.T, tagName string, address string) apiModel.PlcReadRequest {
	t.Helper()
	tag, err := NewTagHandler().ParseTag(address)
	require.NoError(t, err)
	return spiModel.NewDefaultPlcReadRequest(map[string]apiModel.PlcTag{tagName: tag}, []string{tagName}, nil, nil)
}

// readRequestForTags wraps the test's tag names in a minimal PlcReadRequest so
// the decoder has something to dispatch against.
func readRequestForTags(tagNames ...string) apiModel.PlcReadRequest {
	tags := map[string]apiModel.PlcTag{}
	for _, n := range tagNames {
		// We use a fully synthetic tag — the decoder only consults names and the
		// returned response codes / values, not the tag's structure.
		tags[n] = nil
	}
	return spiModel.NewDefaultPlcReadRequest(tags, tagNames, nil, nil)
}

// constructedDataFromTag wraps a single ApplicationTag in BACnetConstructedDataUnspecified
// so we can build the BACnetServiceAckReadProperty response fixture.
func constructedDataFromTag(tag readWriteModel.BACnetApplicationTag) readWriteModel.BACnetConstructedData {
	header := readWriteModel.CreateBACnetTagHeaderBalanced(true, 3, 0)
	element := readWriteModel.NewBACnetConstructedDataElement(header, tag, nil, nil)
	return readWriteModel.NewBACnetConstructedDataUnspecified(
		readWriteModel.CreateBACnetOpeningTag(3),
		header,
		readWriteModel.CreateBACnetClosingTag(3),
		nil,
		[]readWriteModel.BACnetConstructedDataElement{element},
	)
}

func buildReadPropertyAck(t *testing.T, objType uint16, instance uint32, propId readWriteModel.BACnetPropertyIdentifier, tag readWriteModel.BACnetApplicationTag) readWriteModel.APDUComplexAck {
	t.Helper()
	values := constructedDataFromTag(tag)
	serviceAck := readWriteModel.NewBACnetServiceAckReadProperty(
		0,
		readWriteModel.CreateBACnetContextTagObjectIdentifier(0, objType, instance),
		readWriteModel.CreateBACnetPropertyIdentifierTagged(1, uint32(propId)),
		nil,
		values,
	)
	return readWriteModel.NewAPDUComplexAck(false, false, 1, nil, nil, serviceAck, nil, nil)
}

func TestToPlc4xReadResponse_RealPresentValue(t *testing.T) {
	reader := newTestReader(t)
	request := readRequestForAddress(t, "temp", "ANALOG_INPUT,1/PRESENT_VALUE")
	ack := buildReadPropertyAck(
		t,
		uint16(readWriteModel.BACnetObjectType_ANALOG_INPUT),
		1,
		readWriteModel.BACnetPropertyIdentifier_PRESENT_VALUE,
		readWriteModel.CreateBACnetApplicationTagReal(23.5),
	)

	resp, err := reader.ToPlc4xReadResponse(ack, request)
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, apiModel.PlcResponseCode_OK, resp.GetResponseCode("temp"))
	val := resp.GetValue("temp")
	require.NotNil(t, val)
	assert.True(t, val.IsFloat32())
	assert.InDelta(t, 23.5, val.GetFloat32(), 0.001)
}

func TestToPlc4xReadResponse_BooleanPresentValue(t *testing.T) {
	reader := newTestReader(t)
	request := readRequestForAddress(t, "binIn", "BINARY_INPUT,7/PRESENT_VALUE")
	ack := buildReadPropertyAck(
		t,
		uint16(readWriteModel.BACnetObjectType_BINARY_INPUT),
		7,
		readWriteModel.BACnetPropertyIdentifier_PRESENT_VALUE,
		readWriteModel.CreateBACnetApplicationTagBoolean(true),
	)
	resp, err := reader.ToPlc4xReadResponse(ack, request)
	require.NoError(t, err)
	val := resp.GetValue("binIn")
	assert.True(t, val.GetBool())
}

func TestToPlc4xReadResponse_CharacterStringObjectName(t *testing.T) {
	reader := newTestReader(t)
	request := readRequestForAddress(t, "name", "DEVICE,1234/OBJECT_NAME")
	ack := buildReadPropertyAck(
		t,
		uint16(readWriteModel.BACnetObjectType_DEVICE),
		1234,
		readWriteModel.BACnetPropertyIdentifier_OBJECT_NAME,
		readWriteModel.CreateBACnetApplicationTagCharacterString(readWriteModel.BACnetCharacterEncoding_ISO_10646, "JACE/N4"),
	)
	resp, err := reader.ToPlc4xReadResponse(ack, request)
	require.NoError(t, err)
	assert.Equal(t, "JACE/N4", resp.GetValue("name").GetString())
}

func TestToPlc4xReadResponse_UnsignedInteger(t *testing.T) {
	reader := newTestReader(t)
	request := readRequestForAddress(t, "count", "ACCUMULATOR,2/PRESENT_VALUE")
	ack := buildReadPropertyAck(
		t,
		uint16(readWriteModel.BACnetObjectType_ACCUMULATOR),
		2,
		readWriteModel.BACnetPropertyIdentifier_PRESENT_VALUE,
		readWriteModel.CreateBACnetApplicationTagUnsignedInteger(42),
	)
	resp, err := reader.ToPlc4xReadResponse(ack, request)
	require.NoError(t, err)
	assert.Equal(t, uint64(42), resp.GetValue("count").GetUint64())
}

func TestToPlc4xReadResponse_Enumerated(t *testing.T) {
	reader := newTestReader(t)
	request := readRequestForAddress(t, "state", "BINARY_OUTPUT,1/PRESENT_VALUE")
	ack := buildReadPropertyAck(
		t,
		uint16(readWriteModel.BACnetObjectType_BINARY_OUTPUT),
		1,
		readWriteModel.BACnetPropertyIdentifier_PRESENT_VALUE,
		readWriteModel.CreateBACnetApplicationTagEnumerated(1), // ACTIVE
	)
	resp, err := reader.ToPlc4xReadResponse(ack, request)
	require.NoError(t, err)
	assert.Equal(t, uint32(1), resp.GetValue("state").GetUint32())
}

func TestToPlc4xReadResponse_Null(t *testing.T) {
	reader := newTestReader(t)
	request := readRequestForAddress(t, "nullProp", "ANALOG_INPUT,1/OUT_OF_SERVICE")
	ack := buildReadPropertyAck(
		t,
		uint16(readWriteModel.BACnetObjectType_ANALOG_INPUT),
		1,
		readWriteModel.BACnetPropertyIdentifier_OUT_OF_SERVICE,
		readWriteModel.CreateBACnetApplicationTagNull(),
	)
	resp, err := reader.ToPlc4xReadResponse(ack, request)
	require.NoError(t, err)
	val := resp.GetValue("nullProp")
	require.NotNil(t, val)
	assert.Equal(t, apiValues.NULL, val.GetPlcValueType())
}

// readPropertyAckFor builds a ReadProperty ack carrying REAL 12.5 that names the given
// object, property and optional array index, whatever was requested.
func readPropertyAckFor(objectType uint16, instance uint32, property uint32, arrayIndex *uint) readWriteModel.APDUComplexAck {
	var index readWriteModel.BACnetContextTagUnsignedInteger
	if arrayIndex != nil {
		index = readWriteModel.CreateBACnetContextTagUnsignedInteger(2, *arrayIndex)
	}
	serviceAck := readWriteModel.NewBACnetServiceAckReadProperty(
		0,
		readWriteModel.CreateBACnetContextTagObjectIdentifier(0, objectType, instance),
		readWriteModel.CreateBACnetPropertyIdentifierTagged(1, property),
		index,
		constructedDataFromTag(readWriteModel.CreateBACnetApplicationTagReal(12.5)),
	)
	return readWriteModel.NewAPDUComplexAck(false, false, 1, nil, nil, serviceAck, nil, nil)
}

// A ReadProperty ack echoes the object, property and array index it answers. One that
// names anything else is not the answer to this request, so its value must not be
// reported for the requested tag.
func TestToPlc4xReadResponse_RejectsAckForAnotherObjectOrProperty(t *testing.T) {
	analogInput := uint16(readWriteModel.BACnetObjectType_ANALOG_INPUT)
	analogOutput := uint16(readWriteModel.BACnetObjectType_ANALOG_OUTPUT)
	device := uint16(readWriteModel.BACnetObjectType_DEVICE)
	presentValue := uint32(readWriteModel.BACnetPropertyIdentifier_PRESENT_VALUE)
	priorityArray := uint32(readWriteModel.BACnetPropertyIdentifier_PRIORITY_ARRAY)
	for _, tc := range []struct {
		name     string
		address  string
		ack      readWriteModel.APDUComplexAck
		answered string
	}{
		{"other instance", "ANALOG_INPUT,1/PRESENT_VALUE", readPropertyAckFor(analogInput, 2, presentValue, nil), "ANALOG_INPUT,2/PRESENT_VALUE"},
		{"other object type", "ANALOG_INPUT,1/PRESENT_VALUE", readPropertyAckFor(uint16(readWriteModel.BACnetObjectType_ANALOG_VALUE), 1, presentValue, nil), "ANALOG_VALUE,1/PRESENT_VALUE"},
		{"other property", "ANALOG_INPUT,1/PRESENT_VALUE", readPropertyAckFor(analogInput, 1, uint32(readWriteModel.BACnetPropertyIdentifier_MAX_PRES_VALUE), nil), "ANALOG_INPUT,1/MAX_PRES_VALUE"},
		{"unrequested array index", "ANALOG_INPUT,1/PRESENT_VALUE", readPropertyAckFor(analogInput, 1, presentValue, new(uint(1))), "ANALOG_INPUT,1/PRESENT_VALUE[1]"},
		{"other array index", "ANALOG_OUTPUT,1/PRIORITY_ARRAY[3]", readPropertyAckFor(analogOutput, 1, priorityArray, new(uint(4))), "ANALOG_OUTPUT,1/PRIORITY_ARRAY[4]"},
		{"missing array index", "ANALOG_OUTPUT,1/PRIORITY_ARRAY[3]", readPropertyAckFor(analogOutput, 1, priorityArray, nil), "ANALOG_OUTPUT,1/PRIORITY_ARRAY"},
		{"other proprietary object type", "512,7/1000", readPropertyAckFor(513, 7, 1000, nil), "513,7/1000"},
		{"other proprietary property", "512,7/1000", readPropertyAckFor(512, 7, 1001, nil), "512,7/1001"},
		{"wildcard device answered by another object type", "DEVICE,4194303/OBJECT_NAME", readPropertyAckFor(analogInput, 1234, uint32(readWriteModel.BACnetPropertyIdentifier_OBJECT_NAME), nil), "ANALOG_INPUT,1234/OBJECT_NAME"},
		{"specific device answered by another device", "DEVICE,1234/OBJECT_NAME", readPropertyAckFor(device, 1235, uint32(readWriteModel.BACnetPropertyIdentifier_OBJECT_NAME), nil), "DEVICE,1235/OBJECT_NAME"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := newTestReader(t).ToPlc4xReadResponse(tc.ack, readRequestForAddress(t, "tag", tc.address))
			require.Error(t, err, "the ack was decoded as %v", resp)
			assert.Nil(t, resp)
			assert.ErrorContains(t, err, "answers "+tc.answered+", not the requested "+tc.address)
		})
	}
}

func TestToPlc4xReadResponse_AcceptsAckForTheRequestedObjectAndProperty(t *testing.T) {
	for _, tc := range []struct {
		name    string
		address string
		ack     readWriteModel.APDUComplexAck
	}{
		{"array element", "ANALOG_OUTPUT,1/PRIORITY_ARRAY[3]", readPropertyAckFor(uint16(readWriteModel.BACnetObjectType_ANALOG_OUTPUT), 1, uint32(readWriteModel.BACnetPropertyIdentifier_PRIORITY_ARRAY), new(uint(3)))},
		{"proprietary object type and property", "512,7/1000", readPropertyAckFor(512, 7, 1000, nil)},
		// Device instance 4194303 addresses whichever device receives the request, and
		// that device answers with its own instance.
		{"wildcard device instance", "DEVICE,4194303/OBJECT_NAME", readPropertyAckFor(uint16(readWriteModel.BACnetObjectType_DEVICE), 1234, uint32(readWriteModel.BACnetPropertyIdentifier_OBJECT_NAME), nil)},
		{"wildcard device instance by number", "8,4194303/77", readPropertyAckFor(uint16(readWriteModel.BACnetObjectType_DEVICE), 1234, uint32(readWriteModel.BACnetPropertyIdentifier_OBJECT_NAME), nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := newTestReader(t).ToPlc4xReadResponse(tc.ack, readRequestForAddress(t, "tag", tc.address))
			require.NoError(t, err)
			assert.Equal(t, apiModel.PlcResponseCode_OK, resp.GetResponseCode("tag"))
			assert.InDelta(t, 12.5, resp.GetValue("tag").GetFloat32(), 0.001)
		})
	}
}

// An ack must be for the service the request used: a ReadPropertyMultiple ack is not
// the answer to a ReadProperty, nor the reverse.
func TestToPlc4xReadResponse_RejectsAckForTheOtherReadService(t *testing.T) {
	t.Run("ReadPropertyMultiple ack to a ReadProperty", func(t *testing.T) {
		// ANALOG_INPUT,1: Present_Value = REAL 12.5
		apduBytes := []byte{0x30, 1, 0x0E, 0x0C, 0x00, 0x00, 0x00, 0x01, 0x1E, 0x29, 0x55, 0x4E, 0x44, 0x41, 0x48, 0x00, 0x00, 0x4F, 0x1F}
		apdu, err := readWriteModel.APDUParse[readWriteModel.APDU](t.Context(), apduBytes, uint16(len(apduBytes)))
		require.NoError(t, err)
		_, ok := apdu.(readWriteModel.APDUComplexAck).GetServiceAck().(readWriteModel.BACnetServiceAckReadPropertyMultiple)
		require.True(t, ok, "got %T", apdu.(readWriteModel.APDUComplexAck).GetServiceAck())

		resp, err := newTestReader(t).ToPlc4xReadResponse(apdu, readRequestForAddress(t, "pv", "ANALOG_INPUT,1/PRESENT_VALUE"))
		require.Error(t, err, "the ack was decoded as %v", resp)
	})

	t.Run("ReadProperty ack to a ReadPropertyMultiple", func(t *testing.T) {
		tags := map[string]apiModel.PlcTag{}
		for name, address := range map[string]string{"pv": "ANALOG_INPUT,1/PRESENT_VALUE", "other": "ANALOG_INPUT,2/PRESENT_VALUE"} {
			tag, err := NewTagHandler().ParseTag(address)
			require.NoError(t, err)
			tags[name] = tag
		}
		request := spiModel.NewDefaultPlcReadRequest(tags, []string{"pv", "other"}, nil, nil)
		ack := readPropertyAckFor(uint16(readWriteModel.BACnetObjectType_ANALOG_INPUT), 1, uint32(readWriteModel.BACnetPropertyIdentifier_PRESENT_VALUE), nil)

		resp, err := newTestReader(t).ToPlc4xReadResponse(ack, request)
		require.Error(t, err, "the ack was decoded as %v", resp)
	})
}

func TestToPlc4xReadResponse_RejectsReadPropertyAckForATagOfAnotherDriver(t *testing.T) {
	ack := readPropertyAckFor(uint16(readWriteModel.BACnetObjectType_ANALOG_INPUT), 1, uint32(readWriteModel.BACnetPropertyIdentifier_PRESENT_VALUE), nil)
	_, err := newTestReader(t).ToPlc4xReadResponse(ack, readRequestForTags("foreign"))
	assert.ErrorContains(t, err, "tag foreign is not a BACnet property tag")
}

// ── Error / Reject / Abort paths ───────────────────────────────────────────

func buildErrorAPDU(class readWriteModel.ErrorClass, code readWriteModel.ErrorCode) readWriteModel.APDUError {
	header := readWriteModel.CreateBACnetTagHeaderBalanced(false, 9, 1)
	bacError := readWriteModel.NewError(
		readWriteModel.NewErrorClassTagged(header, class, 0),
		readWriteModel.NewErrorCodeTagged(header, code, 0),
	)
	general := readWriteModel.NewBACnetErrorGeneral(bacError)
	return readWriteModel.NewAPDUError(1, readWriteModel.BACnetConfirmedServiceChoice_READ_PROPERTY, general)
}

func TestToPlc4xReadResponse_UnknownObjectError(t *testing.T) {
	reader := newTestReader(t)
	request := readRequestForTags("missing")
	apdu := buildErrorAPDU(readWriteModel.ErrorClass_OBJECT, readWriteModel.ErrorCode_UNKNOWN_OBJECT)
	resp, err := reader.ToPlc4xReadResponse(apdu, request)
	require.NoError(t, err)
	assert.Equal(t, apiModel.PlcResponseCode_NOT_FOUND, resp.GetResponseCode("missing"))
}

func TestToPlc4xReadResponse_UnknownPropertyError(t *testing.T) {
	reader := newTestReader(t)
	request := readRequestForTags("badProp")
	apdu := buildErrorAPDU(readWriteModel.ErrorClass_PROPERTY, readWriteModel.ErrorCode_UNKNOWN_PROPERTY)
	resp, err := reader.ToPlc4xReadResponse(apdu, request)
	require.NoError(t, err)
	assert.Equal(t, apiModel.PlcResponseCode_INVALID_ADDRESS, resp.GetResponseCode("badProp"))
}

func TestToPlc4xReadResponse_WriteAccessDenied(t *testing.T) {
	reader := newTestReader(t)
	request := readRequestForTags("ro")
	apdu := buildErrorAPDU(readWriteModel.ErrorClass_PROPERTY, readWriteModel.ErrorCode_WRITE_ACCESS_DENIED)
	resp, err := reader.ToPlc4xReadResponse(apdu, request)
	require.NoError(t, err)
	assert.Equal(t, apiModel.PlcResponseCode_ACCESS_DENIED, resp.GetResponseCode("ro"))
}

func TestToPlc4xReadResponse_AbortSegmentationNotSupported(t *testing.T) {
	reader := newTestReader(t)
	request := readRequestForTags("a")
	abort := readWriteModel.NewAPDUAbort(false, 1,
		readWriteModel.NewBACnetAbortReasonTagged(1, readWriteModel.BACnetAbortReason_SEGMENTATION_NOT_SUPPORTED, 0))
	resp, err := reader.ToPlc4xReadResponse(abort, request)
	require.NoError(t, err)
	assert.Equal(t, apiModel.PlcResponseCode_UNSUPPORTED, resp.GetResponseCode("a"))
}

func TestToPlc4xReadResponse_AbortOther(t *testing.T) {
	reader := newTestReader(t)
	request := readRequestForTags("a")
	abort := readWriteModel.NewAPDUAbort(false, 1,
		readWriteModel.NewBACnetAbortReasonTagged(1, readWriteModel.BACnetAbortReason_BUFFER_OVERFLOW, 0))
	resp, err := reader.ToPlc4xReadResponse(abort, request)
	require.NoError(t, err)
	assert.Equal(t, apiModel.PlcResponseCode_INTERNAL_ERROR, resp.GetResponseCode("a"))
}

func TestToPlc4xReadResponse_Reject(t *testing.T) {
	reader := newTestReader(t)
	request := readRequestForTags("r")
	reject := readWriteModel.NewAPDUReject(1,
		readWriteModel.NewBACnetRejectReasonTagged(1, readWriteModel.BACnetRejectReason_UNRECOGNIZED_SERVICE, 0))
	resp, err := reader.ToPlc4xReadResponse(reject, request)
	require.NoError(t, err)
	assert.Equal(t, apiModel.PlcResponseCode_INVALID_DATA, resp.GetResponseCode("r"))
}

func TestToPlc4xReadResponse_Segmented_DefensiveFallback(t *testing.T) {
	reader := newTestReader(t)
	request := readRequestForTags("big")
	serviceAck := readWriteModel.NewBACnetServiceAckReadProperty(
		0,
		readWriteModel.CreateBACnetContextTagObjectIdentifier(0, uint16(readWriteModel.BACnetObjectType_DEVICE), 1),
		readWriteModel.CreateBACnetPropertyIdentifierTagged(1, uint32(readWriteModel.BACnetPropertyIdentifier_OBJECT_LIST)),
		nil,
		constructedDataFromTag(readWriteModel.CreateBACnetApplicationTagNull()),
	)
	// In the live read flow a segmented APDU is intercepted and reassembled
	// before ToPlc4xReadResponse. Reaching decodeComplexAck with a segmented
	// APDU is unexpected, so it falls back to UNSUPPORTED rather than panicking.
	apdu := readWriteModel.NewAPDUComplexAck(true, true, 1, nil, nil, serviceAck, nil, nil)
	resp, err := reader.ToPlc4xReadResponse(apdu, request)
	require.NoError(t, err)
	assert.Equal(t, apiModel.PlcResponseCode_UNSUPPORTED, resp.GetResponseCode("big"))
}

// TestReassembledSegments_RoundTrip verifies the core segmentation path: a real
// service ack serialized and split across two APDUComplexAck segments is
// reassembled, reparsed, and decoded back into the original value.
func TestReassembledSegments_RoundTrip(t *testing.T) {
	reader := newTestReader(t)
	request := readRequestForAddress(t, "big", "ANALOG_INPUT,1/PRESENT_VALUE")

	serviceAck := readWriteModel.NewBACnetServiceAckReadProperty(
		0,
		readWriteModel.CreateBACnetContextTagObjectIdentifier(0, uint16(readWriteModel.BACnetObjectType_ANALOG_INPUT), 1),
		readWriteModel.CreateBACnetPropertyIdentifierTagged(1, uint32(readWriteModel.BACnetPropertyIdentifier_PRESENT_VALUE)),
		nil,
		constructedDataFromTag(readWriteModel.CreateBACnetApplicationTagReal(23.5)),
	)
	fullBytes, err := serviceAck.Serialize()
	require.NoError(t, err)
	require.Greater(t, len(fullBytes), 2)

	// Split the serialized service ack across two segments. Segment 0 carries
	// the service-choice byte (as the wire format does); concatenation restores
	// the original bytes.
	split := len(fullBytes) / 2
	seg0 := readWriteModel.NewAPDUComplexAck(true, true, 7, ptrU8(0), ptrU8(1), nil, nil, fullBytes[:split])
	seg1 := readWriteModel.NewAPDUComplexAck(true, false, 7, ptrU8(1), ptrU8(1), nil, nil, fullBytes[split:])

	r := NewInboundReassembler(7, 1, testMaxSegments, testMaxBytes)
	ack0, err := r.AcceptSegment(seg0)
	require.NoError(t, err)
	require.NotNil(t, ack0)
	require.False(t, r.Complete())
	_, err = r.AcceptSegment(seg1)
	require.NoError(t, err)
	require.True(t, r.Complete())
	require.Equal(t, fullBytes, r.Bytes())

	parsed, err := readWriteModel.BACnetServiceAckParse[readWriteModel.BACnetServiceAck](context.Background(), r.Bytes(), uint32(len(r.Bytes())))
	require.NoError(t, err)

	resp, err := reader.decodeServiceAck(parsed, request)
	require.NoError(t, err)
	assert.Equal(t, apiModel.PlcResponseCode_OK, resp.GetResponseCode("big"))
	val := resp.GetValue("big")
	require.NotNil(t, val)
	assert.InDelta(t, 23.5, val.GetFloat32(), 0.001)
}

// The identity check also applies to an ack reassembled from segments.
func TestReassembledSegments_AckForAnotherObjectIsRejected(t *testing.T) {
	serviceAck := readWriteModel.NewBACnetServiceAckReadProperty(
		0,
		readWriteModel.CreateBACnetContextTagObjectIdentifier(0, uint16(readWriteModel.BACnetObjectType_ANALOG_INPUT), 2),
		readWriteModel.CreateBACnetPropertyIdentifierTagged(1, uint32(readWriteModel.BACnetPropertyIdentifier_PRESENT_VALUE)),
		nil,
		constructedDataFromTag(readWriteModel.CreateBACnetApplicationTagReal(23.5)),
	)
	fullBytes, err := serviceAck.Serialize()
	require.NoError(t, err)
	split := len(fullBytes) / 2
	r := NewInboundReassembler(7, 1, testMaxSegments, testMaxBytes)
	_, err = r.AcceptSegment(readWriteModel.NewAPDUComplexAck(true, true, 7, ptrU8(0), ptrU8(1), nil, nil, fullBytes[:split]))
	require.NoError(t, err)
	_, err = r.AcceptSegment(readWriteModel.NewAPDUComplexAck(true, false, 7, ptrU8(1), ptrU8(1), nil, nil, fullBytes[split:]))
	require.NoError(t, err)
	require.True(t, r.Complete())
	parsed, err := readWriteModel.BACnetServiceAckParse[readWriteModel.BACnetServiceAck](context.Background(), r.Bytes(), uint32(len(r.Bytes())))
	require.NoError(t, err)

	resp, err := newTestReader(t).decodeServiceAck(parsed, readRequestForAddress(t, "big", "ANALOG_INPUT,1/PRESENT_VALUE"))
	require.Error(t, err, "the ack was decoded as %v", resp)
	assert.ErrorContains(t, err, "ANALOG_INPUT,2/PRESENT_VALUE")
}

//go:fix inline
func ptrU8(v uint8) *uint8 { return new(v) }

// ── ValueDecoder unit tests ───────────────────────────────────────────────

func TestAppTagToPlcValue_AllPrimitiveTypes(t *testing.T) {
	cases := []struct {
		name string
		tag  readWriteModel.BACnetApplicationTag
		eval func(t *testing.T, v apiValues.PlcValue)
	}{
		{"nil", nil, func(t *testing.T, v apiValues.PlcValue) { assert.Equal(t, apiValues.NULL, v.GetPlcValueType()) }},
		{"null tag", readWriteModel.CreateBACnetApplicationTagNull(), func(t *testing.T, v apiValues.PlcValue) { assert.Equal(t, apiValues.NULL, v.GetPlcValueType()) }},
		{"bool true", readWriteModel.CreateBACnetApplicationTagBoolean(true), func(t *testing.T, v apiValues.PlcValue) { assert.True(t, v.GetBool()) }},
		{"unsigned 7", readWriteModel.CreateBACnetApplicationTagUnsignedInteger(7), func(t *testing.T, v apiValues.PlcValue) { assert.Equal(t, uint64(7), v.GetUint64()) }},
		{"signed -3", readWriteModel.CreateBACnetApplicationTagSignedInteger(-3), func(t *testing.T, v apiValues.PlcValue) { assert.Equal(t, int64(-3), v.GetInt64()) }},
		{"real 3.5", readWriteModel.CreateBACnetApplicationTagReal(3.5), func(t *testing.T, v apiValues.PlcValue) { assert.InDelta(t, 3.5, v.GetFloat32(), 1e-6) }},
		{"double 1.25", readWriteModel.CreateBACnetApplicationTagDouble(1.25), func(t *testing.T, v apiValues.PlcValue) { assert.InDelta(t, 1.25, v.GetFloat64(), 1e-9) }},
		{"character string", readWriteModel.CreateBACnetApplicationTagCharacterString(readWriteModel.BACnetCharacterEncoding_ISO_10646, "hi"), func(t *testing.T, v apiValues.PlcValue) { assert.Equal(t, "hi", v.GetString()) }},
		{"octet string", readWriteModel.CreateBACnetApplicationTagOctetString([]byte{0xCA, 0xFE}), func(t *testing.T, v apiValues.PlcValue) { assert.Equal(t, []byte{0xCA, 0xFE}, v.GetRaw()) }},
		{"enumerated 4", readWriteModel.CreateBACnetApplicationTagEnumerated(4), func(t *testing.T, v apiValues.PlcValue) { assert.Equal(t, uint32(4), v.GetUint32()) }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			c.eval(t, appTagToPlcValue(c.tag))
		})
	}
}

func TestBitsToBytes(t *testing.T) {
	cases := []struct {
		name string
		in   []bool
		want []byte
	}{
		{"empty", nil, []byte{}},
		{"all-zero byte", []bool{false, false, false, false, false, false, false, false}, []byte{0x00}},
		{"all-one byte", []bool{true, true, true, true, true, true, true, true}, []byte{0xFF}},
		{"mixed MSB", []bool{true, false, true, false, false, false, false, false}, []byte{0xA0}},
		{"partial trailing", []bool{true, true, true}, []byte{0xE0}},
		{"9 bits two bytes", []bool{true, false, false, false, false, false, false, false, true}, []byte{0x80, 0x80}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := bitsToBytes(c.in)
			if len(c.want) == 0 {
				assert.Empty(t, got)
			} else {
				assert.Equal(t, c.want, got)
			}
		})
	}
}

func TestConstructedDataToPlcValue_NilGivesNull(t *testing.T) {
	v := constructedDataToPlcValue(nil)
	assert.Equal(t, apiValues.NULL, v.GetPlcValueType())
}

func TestConstructedDataToPlcValue_UnspecifiedSingle(t *testing.T) {
	cd := constructedDataFromTag(readWriteModel.CreateBACnetApplicationTagReal(1.5))
	v := constructedDataToPlcValue(cd)
	assert.InDelta(t, 1.5, v.GetFloat32(), 1e-6)
}

func TestMapErrorClassCodeToResponseCode(t *testing.T) {
	cases := []struct {
		class readWriteModel.ErrorClass
		code  readWriteModel.ErrorCode
		want  apiModel.PlcResponseCode
	}{
		{readWriteModel.ErrorClass_OBJECT, readWriteModel.ErrorCode_UNKNOWN_OBJECT, apiModel.PlcResponseCode_NOT_FOUND},
		{readWriteModel.ErrorClass_PROPERTY, readWriteModel.ErrorCode_UNKNOWN_PROPERTY, apiModel.PlcResponseCode_INVALID_ADDRESS},
		{readWriteModel.ErrorClass_PROPERTY, readWriteModel.ErrorCode_WRITE_ACCESS_DENIED, apiModel.PlcResponseCode_ACCESS_DENIED},
		{readWriteModel.ErrorClass_DEVICE, readWriteModel.ErrorCode_OPERATIONAL_PROBLEM, apiModel.PlcResponseCode_REMOTE_ERROR},
		{readWriteModel.ErrorClass_SECURITY, readWriteModel.ErrorCode_OTHER, apiModel.PlcResponseCode_REMOTE_ERROR}, // unmapped → REMOTE_ERROR
	}
	for _, c := range cases {
		got := mapErrorClassCodeToResponseCode(c.class, c.code)
		assert.Equal(t, c.want, got, "class=%v code=%v", c.class, c.code)
	}
}

// Defensive: PlcRawByteArray expose value via GetRaw — keep tied to spi/values
// behavior so future changes there flag here.
var _ = spiValues.NewPlcRawByteArray
