package transformz

import (
	"fmt"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"log/slog"
	"os"
	"testing"
)

func TestFoo(t *testing.T) {
	registerDescriptorz(t)
}

func registerDescriptorz(t *testing.T) {
	protofile, err := os.ReadFile("../../model/models.pb")
	require.NoError(t, err)

	fdSet := &descriptorpb.FileDescriptorSet{}
	err = proto.Unmarshal(protofile, fdSet)
	require.NoError(t, err)

	//protoregistry.GlobalFiles.RangeFiles(func(descriptor protoreflect.FileDescriptor) bool {
	//	slog.Info("$$$RANGEFILES", "descriptor", fmt.Sprintf("%+v", descriptor))
	//	return true
	//})

	//modelsProto := fdSet.GetFile()[0]
	for _, fileDescriptorProto := range fdSet.GetFile() {
		slog.Info("%%%", "fileDescriptorProto", fmt.Sprintf("%+v", fileDescriptorProto))
		//fileDescriptorProto.Name//used as the path in the protogregistry.GlobalFiles

		_, err := protoregistry.GlobalFiles.FindFileByPath(*fileDescriptorProto.Name)
		//_, err := protoregistry.GlobalFiles.FindFileByPath("shar-workflow/models.proto")
		//if errors.Is(err, protoregistry.NotFound) {
		fdr, err := protodesc.NewFile(fileDescriptorProto, protoregistry.GlobalFiles)
		require.NoError(t, err)

		err = protoregistry.GlobalFiles.RegisterFile(fdr)
		require.NoError(t, err)

		for _, messageDescriptorProto := range fileDescriptorProto.MessageType {
			messageDescriptor := fdr.Messages().ByName(protoreflect.Name(*messageDescriptorProto.Name))
			messageDescriptorType := dynamicpb.NewMessageType(messageDescriptor)

			err := protoregistry.GlobalTypes.RegisterMessage(messageDescriptorType)
			require.NoError(t, err)
		}
		//} else if err != nil {
		//	panic(err)
		//}

		//protoregistry.GlobalTypes.RangeMessages(func(msgType protoreflect.MessageType) bool {
		//	slog.Info("$$$msgType " + string(msgType.Descriptor().FullName()))
		//	return true
		//})

	}
}
