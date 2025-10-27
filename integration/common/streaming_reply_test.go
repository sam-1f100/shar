package common

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	task "gitlab.com/shar-workflow/shar/client"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/ctxkey"
	"gitlab.com/shar-workflow/shar/common/data"
	"gitlab.com/shar-workflow/shar/common/middleware"
	"gitlab.com/shar-workflow/shar/common/telemetry"
	api2 "gitlab.com/shar-workflow/shar/internal/client/api"
	"gitlab.com/shar-workflow/shar/internal/common/constants"
	integration_support "gitlab.com/shar-workflow/shar/internal/integration-support"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/api"
)

func TestStreamingReply(t *testing.T) {
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()
	nc, err := tst.GetNats()
	assert.NoError(t, err)
	var topic = "Test.Topic"

	var sentLock sync.Mutex
	sent := 0
	var receivedLock sync.Mutex
	received := 0

	// emulate server
	lSub, err := common.StreamingReplyServer(nc, topic, func(msg *nats.Msg, ret chan *nats.Msg, errs chan error) {
		for i := byte(0); i < 5; i++ {
			sentLock.Lock()
			sent++
			sentLock.Unlock()
			msg := nats.NewMsg("reply")
			msg.Data = []byte{i}
			ret <- msg
		}
	})
	assert.NoError(t, err)
	defer func() {
		err := lSub.Unsubscribe()
		assert.NoError(t, err)
	}()

	//i := 0
	// Emulate Client
	msg := nats.NewMsg(topic)
	err = common.StreamingReplyClient(ctx, nc, msg, func(msg *nats.Msg) error {
		receivedLock.Lock()
		received++
		receivedLock.Unlock()
		return nil
	})
	assert.NoError(t, err)
	assert.Equal(t, sent, received)
}

func TestStreamingReplyClientError(t *testing.T) {
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()
	nc, err := tst.GetNats()
	assert.NoError(t, err)
	var topic = "Test.Topic"

	var sentLock sync.Mutex
	sent := 0
	var receivedLock sync.Mutex
	received := 0

	// emulate server
	lSub, err := common.StreamingReplyServer(nc, topic, func(msg *nats.Msg, ret chan *nats.Msg, errs chan error) {
		for i := byte(0); i < 100; i++ {
			sentLock.Lock()
			sent++
			sentLock.Unlock()
			msg := nats.NewMsg("reply")
			msg.Data = []byte{i}
			ret <- msg
			time.Sleep(10 * time.Millisecond)
		}
	})
	assert.NoError(t, err)
	defer func() {
		err := lSub.Unsubscribe()
		assert.NoError(t, err)
	}()

	//i := 0
	// Emulate Client
	msg := nats.NewMsg(topic)
	err = common.StreamingReplyClient(ctx, nc, msg, func(msg *nats.Msg) error {
		receivedLock.Lock()
		defer receivedLock.Unlock()
		received++
		if received == 10 {
			return fmt.Errorf("test receive error: %w", errors.New("cancelled"))
		}
		return nil
	})
	assert.Error(t, err)
	receivedLock.Lock()
	assert.Equal(t, received, 10)
	receivedLock.Unlock()
	sentLock.Lock()
	assert.Less(t, sent, 100)
	sentLock.Unlock()
}

func TestStreamingReplyClientCancel(t *testing.T) {
	ctx, span := tst.CreateContext(context.Background(), t)
	defer span.End()
	nc, err := tst.GetNats()
	assert.NoError(t, err)
	var topic = "Test.Topic"

	var sentLock sync.Mutex
	sent := 0
	var receivedLock sync.Mutex
	received := 0

	// emulate server
	lSub, err := common.StreamingReplyServer(nc, topic, func(msg *nats.Msg, ret chan *nats.Msg, errs chan error) {
		for i := byte(0); i < 100; i++ {
			sentLock.Lock()
			sent++
			sentLock.Unlock()
			msg := nats.NewMsg("reply")
			msg.Data = []byte{i}
			ret <- msg
			time.Sleep(10 * time.Millisecond)
		}
	})
	assert.NoError(t, err)
	defer func() {
		err := lSub.Unsubscribe()
		assert.NoError(t, err)
	}()

	//i := 0
	// Emulate Client
	msg := nats.NewMsg(topic)
	err = common.StreamingReplyClient(ctx, nc, msg, func(msg *nats.Msg) error {
		receivedLock.Lock()
		defer receivedLock.Unlock()
		received++
		if received == 10 {
			return common.ErrStreamCancel
		}
		return nil
	})
	assert.NoError(t, err)
	assert.Equal(t, received, 10)
	sentLock.Lock()
	assert.Less(t, sent, 100)
	sentLock.Unlock()
}

func TestStreamingReplyServerError(t *testing.T) {
	tst.CreateContext(context.Background(), t)
	nc, err := tst.GetNats()

	assert.NoError(t, err)
	var topic = "Test.Topic"

	var sentLock sync.Mutex
	sent := 0
	var receivedLock sync.Mutex
	received := 0
	// emulate server
	lSub, err := common.StreamingReplyServer(nc, topic, func(msg *nats.Msg, ret chan *nats.Msg, errs chan error) {
		for i := byte(0); i < 100; i++ {
			msg := nats.NewMsg("reply")
			msg.Data = []byte{i}
			sentLock.Lock()
			if sent < 10 {
				sent++
				ret <- msg
			} else {
				errs <- errors.New("server error")
				sentLock.Unlock()
				break
			}
			sentLock.Unlock()

		}
	})
	assert.NoError(t, err)
	defer func() {
		err := lSub.Unsubscribe()
		assert.NoError(t, err)
	}()

	//i := 0
	// Emulate Client
	msg := nats.NewMsg(topic)
	ctx := context.Background()
	err = common.StreamingReplyClient(ctx, nc, msg, func(msg *nats.Msg) error {
		receivedLock.Lock()
		received++
		receivedLock.Unlock()
		return nil
	})
	assert.Error(t, err)
	receivedLock.Lock()
	sentLock.Lock()
	assert.Equal(t, sent, received)
	assert.Equal(t, received, 10)
	sentLock.Unlock()
	receivedLock.Unlock()
}

func TestStreamingAPI(t *testing.T) {
	it := integration_support.NewIntegration(false, "common", nil)
	it.Setup()
	defer it.Teardown()
	nc, err := it.GetNats()
	assert.NoError(t, err)
	client := task.New()
	ctx := context.Background()
	ctx = context.WithValue(ctx, ctxkey.SharNamespace, constants.DEFAULT)
	err = client.Dial(ctx, it.NatsURL)
	assert.NoError(t, err)
	var topic = "Test.Topic"
	var topic2 = "Test.Topic.Err"
	subList := sync.Map{}
	serverMW := []middleware.Receive{
		telemetry.CtxWithTraceParentFromNatsMsgMiddleware(),
		telemetry.NatsMsgToCtxWithSpanMiddleware(),
	}
	err = api.ListenReturnStream(nc, true, &subList, topic, serverMW, &model.ListExecutionRequest{}, testAPIFunc)
	assert.NoError(t, err)
	err = api.ListenReturnStream(nc, true, &subList, topic2, serverMW, &model.ListExecutionRequest{}, testAPIFuncErr)
	assert.NoError(t, err)
	req := &model.ListExecutionRequest{}
	v := client.ExpectedCompatibleServerVersion
	assert.NoError(t, err)
	err = api2.CallReturnStream(ctx, nc, topic, v, []middleware.Send{telemetry.CtxSpanToNatsMsgMiddleware()}, req, &model.Execution{}, func(ret *model.Execution) error {
		fmt.Printf("%v\n", ret)
		return nil
	})
	assert.NoError(t, err)
	err = api2.CallReturnStream(ctx, nc, topic2, v, []middleware.Send{telemetry.CtxSpanToNatsMsgMiddleware()}, req, &model.Execution{}, func(ret *model.Execution) error {
		fmt.Printf("%v\n", ret)
		return nil
	})
	assert.ErrorContains(t, err, "code 13: test error")
	err = api2.CallReturnStream(ctx, nc, topic, v, []middleware.Send{telemetry.CtxSpanToNatsMsgMiddleware()}, req, &model.Execution{}, func(ret *model.Execution) error {
		return fmt.Errorf("call and return stream: %w", errors.New("one bang and the client is gone"))
	})
	assert.Error(t, err)
}

func testAPIFunc(ctx context.Context, req *model.ListExecutionRequest) <-chan data.Result[*model.Execution] {
	ret := make(chan data.Result[*model.Execution])
	go func() {
		defer close(ret)
		for i := 0; i < 5; i++ {
			r := &model.Execution{}
			r.ExecutionId = strconv.Itoa(i)
			r.WorkflowId = strconv.Itoa(i)
			r.ProcessInstanceId = []string{strconv.Itoa(i)}
			ret <- data.Result[*model.Execution]{Value: r}
		}
	}()
	return ret
}

func testAPIFuncErr(ctx context.Context, req *model.ListExecutionRequest) <-chan data.Result[*model.Execution] {
	ret := make(chan data.Result[*model.Execution])
	go func() {
		defer close(ret)
		for i := 0; i < 5; i++ {
			r := &model.Execution{}
			r.ExecutionId = strconv.Itoa(i)
			r.WorkflowId = strconv.Itoa(i)
			r.ProcessInstanceId = []string{strconv.Itoa(i)}
			if i == 4 {
				ret <- data.Result[*model.Execution]{Err: errors.New("test error")}
				continue
			}
			ret <- data.Result[*model.Execution]{Value: r}
		}
	}()
	return ret
}
