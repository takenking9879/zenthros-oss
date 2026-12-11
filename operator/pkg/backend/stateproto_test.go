// SPDX-License-Identifier: Apache-2.0

package backend

import (
	"reflect"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	agentpb "github.com/takenking9879/zenthros-oss/operator/internal/grpc/gen"
)

// Every field of the agent's JobStatus goes through JobStateOf and comes
// back by ProtoJobState: a field added to the message and left out of
// either side fails here, for the hub and the agent at once.
func TestEveryJobStatusFieldGoesBothWays(t *testing.T) {
	exit := int32(3)
	status := &agentpb.JobStatus{ExitCode: &exit}
	message := status.ProtoReflect()
	fields := message.Descriptor().Fields()
	for i := range fields.Len() {
		field := fields.Get(i)
		switch {
		case field.IsList():
			item := message.NewField(field).List().NewElement().Message()
			itemFields := item.Descriptor().Fields()
			for j := range itemFields.Len() {
				item.Set(itemFields.Get(j), filled(itemFields.Get(j)))
			}
			list := message.Mutable(field).List()
			list.Append(protoreflect.ValueOfMessage(item))
		case field.Name() == "exit_code":
		default:
			message.Set(field, filled(field))
		}
	}
	back := ProtoJobState(JobStateOf(status))
	if !proto.Equal(back, status) {
		t.Fatalf("a JobStatus came back changed:\n sent %v\n back %v", status, back)
	}
	if !reflect.DeepEqual(JobStateOf(back), JobStateOf(status)) {
		t.Fatal("the state read twice differs")
	}
}

// filled is a value that is not the field's zero.
func filled(field protoreflect.FieldDescriptor) protoreflect.Value {
	switch field.Kind() {
	case protoreflect.StringKind:
		return protoreflect.ValueOfString("x-" + string(field.Name()))
	case protoreflect.Int32Kind:
		return protoreflect.ValueOfInt32(7)
	case protoreflect.Int64Kind:
		return protoreflect.ValueOfInt64(1_700_000_000)
	case protoreflect.BoolKind:
		return protoreflect.ValueOfBool(true)
	}
	panic("a JobStatus field of a kind this test does not fill: " + string(field.Name()))
}
