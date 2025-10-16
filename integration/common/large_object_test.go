package common

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/logx"
	"gitlab.com/shar-workflow/shar/model"
)

func TestLargeObject(t *testing.T) {
	t.Parallel()

	js, err := tst.GetJetstream()
	require.NoError(t, err)

	ctx := context.Background()
	lockingKV, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:  "testlock",
		TTL:     time.Second * 2,
		Storage: jetstream.MemoryStorage,
	})
	require.NoError(t, err)

	objectStore, err := js.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{
		Bucket:  "testobj",
		Storage: jetstream.MemoryStorage,
	})
	require.NoError(t, err)

	testCases := map[string]func(t *testing.T, largeObjStore jetstream.ObjectStore, lockingKV jetstream.KeyValue){
		"Large byte array Save and Load": func(t *testing.T, largeObjStore jetstream.ObjectStore, lockingKV jetstream.KeyValue) {
			testUid := ksuid.New().String()
			testKey := fmt.Sprintf("testKey-%s", testUid)

			rctx, cancel := context.WithTimeout(ctx, time.Second*1)
			defer cancel()
			err = common.SaveLarge(rctx, largeObjStore, lockingKV, testKey, []byte("hello"))
			require.NoError(t, err)
			rctx, cancel2 := context.WithTimeout(ctx, time.Second*1)
			defer cancel2()
			b, err := common.LoadLarge(rctx, largeObjStore, lockingKV, testKey)
			require.NoError(t, err)
			assert.Equal(t, "hello", string(b))
		},
		"Large Object array Save and Load": func(t *testing.T, largeObjStore jetstream.ObjectStore, lockingKV jetstream.KeyValue) {
			testUid := ksuid.New().String()
			testKey := fmt.Sprintf("testKey-%s", testUid)

			testThing := &model.Gateway{
				MetExpectations: map[string]string{"dummy": "someExpectation"},
				Vars:            [][]byte{},
				Visits:          0,
			}

			rctx, cancel := context.WithTimeout(ctx, time.Second*1)
			rctx, _ = logx.ContextWith(rctx, "TestLargeObjSaveLoad")
			defer cancel()
			err = common.SaveLargeObj(rctx, largeObjStore, lockingKV, testKey, testThing)
			require.NoError(t, err)
			rctx, cancel2 := context.WithTimeout(ctx, time.Second*1)
			rctx, _ = logx.ContextWith(rctx, "TestLargeObjSaveLoad")
			defer cancel2()

			newThing := &model.Gateway{}
			err = common.LoadLargeObj(rctx, largeObjStore, lockingKV, testKey, newThing)
			require.NoError(t, err)
			assert.Equal(t, "someExpectation", newThing.MetExpectations["dummy"])
		},
		"Large Object Update": func(t *testing.T, largeObjStore jetstream.ObjectStore, lockingKV jetstream.KeyValue) {
			testUid := ksuid.New().String()
			testKey := fmt.Sprintf("testKey-%s", testUid)

			testThing := &model.Gateway{
				MetExpectations: map[string]string{"dummy": "someExpectation"},
				Vars:            [][]byte{},
				Visits:          0,
			}

			rctx, cancel := context.WithTimeout(ctx, time.Second*1)
			defer cancel()
			err = common.SaveLargeObj(rctx, largeObjStore, lockingKV, testKey, testThing)
			require.NoError(t, err)
			rctx, cancel2 := context.WithTimeout(ctx, time.Second*1)
			defer cancel2()
			emptyTestThing := &model.Gateway{}
			_, err = common.UpdateLargeObj(rctx, largeObjStore, lockingKV, testKey, emptyTestThing, func(v *model.Gateway) (*model.Gateway, error) {
				v.MetExpectations["new"] = "newExpectation"
				return v, nil
			})
			require.NoError(t, err)
			rctx, cancel3 := context.WithTimeout(ctx, time.Second*1)
			defer cancel3()
			newThing := &model.Gateway{}
			err = common.LoadLargeObj(rctx, largeObjStore, lockingKV, testKey, newThing)
			require.NoError(t, err)
			assert.Equal(t, "someExpectation", newThing.MetExpectations["dummy"])
		},
		"Large Object Delete": func(t *testing.T, largeObjStore jetstream.ObjectStore, lockingKV jetstream.KeyValue) {
			testUid := ksuid.New().String()
			testKey := fmt.Sprintf("testKey-%s", testUid)

			testThing := &model.Gateway{
				MetExpectations: map[string]string{"dummy": "someExpectation"},
				Vars:            [][]byte{},
				Visits:          0,
			}

			rctx, cancel := context.WithTimeout(ctx, time.Second*1)
			defer cancel()
			err = common.SaveLargeObj(rctx, largeObjStore, lockingKV, testKey, testThing)
			require.NoError(t, err)
			rctx, cancel2 := context.WithTimeout(ctx, time.Second*1)
			defer cancel2()
			err = common.DeleteLarge(rctx, largeObjStore, lockingKV, testKey)
			require.NoError(t, err)
			_, err := largeObjStore.Get(ctx, testKey)
			assert.ErrorIs(t, err, jetstream.ErrObjectNotFound)
		},
	}

	for testName, testCase := range testCases {
		t.Run(testName, func(t *testing.T) {
			t.Parallel()
			testCase(t, objectStore, lockingKV)
		})
	}
}
