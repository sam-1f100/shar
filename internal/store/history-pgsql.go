package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"gitlab.com/shar-workflow/shar/common"
	"gitlab.com/shar-workflow/shar/common/data"
	"gitlab.com/shar-workflow/shar/common/header"
	"gitlab.com/shar-workflow/shar/common/subj"
	"gitlab.com/shar-workflow/shar/common/telemetry"
	"gitlab.com/shar-workflow/shar/model"
	"gitlab.com/shar-workflow/shar/server/messages"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
)

// NewPGHistory creates a new history store based upon a postgres table
func NewPGHistory(nats common.NatsConn, conn *pgxpool.Pool) *pgHistoryStore {
	s := &pgHistoryStore{
		conn: conn,
		nats: nats,
	}
	return s
}

type pgHistoryStore struct {
	conn *pgxpool.Pool
	nats common.NatsConn
}

func (s *pgHistoryStore) Delete(ctx context.Context, ns string, processInstanceId string) error {
	txn, err := s.conn.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}

	rows, err := txn.Query(ctx, "SELECT state FROM shar_store.history WHERE processinstanceid = $1 and ns = $2", processInstanceId, ns)
	if err != nil {
		return fmt.Errorf("get history items: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			eStr := "get history item"
			if errRb := txn.Rollback(ctx); err != nil {
				return fmt.Errorf("%s: %s: rollback transaction: %w", eStr, err.Error(), errRb)
			}
			return fmt.Errorf("%s: %w", eStr, err)
		}
		msg := nats.NewMsg(subj.NS(messages.WorkflowSystemHistoryArchive, ns))
		msg.Header.Add("KEY", "") // TODO: Make key
		msg.Header.Add(header.SharNamespace, ns)
		if spCtx := trace.SpanContextFromContext(ctx); spCtx.IsValid() {
			msg.Header.Add("traceparent", telemetry.NewTraceParent(spCtx.TraceID(), spCtx.SpanID()))
		}
		msg.Data = vals[0].([]byte)
		if pubErr := s.nats.PublishMsg(msg); pubErr != nil {
			fmt.Println(pubErr)
			eStr := "publish workflow history archive item"
			if errRb := txn.Rollback(ctx); err != nil {
				return fmt.Errorf("%s: %s: rollback transaction: %w", eStr, pubErr.Error(), errRb)
			}
			return fmt.Errorf("%s: %w", eStr, pubErr)
		}
	}
	rows.Close()
	if _, err := txn.Exec(ctx, "DELETE FROM shar_store.history WHERE processinstanceid = $1 AND ns = $2", processInstanceId, ns); err != nil {
		eStr := "publish workflow history archive item"
		if errRb := txn.Rollback(ctx); err != nil {
			return fmt.Errorf("%s: %s: rollback transaction: %w", eStr, err.Error(), errRb)
		}
		return fmt.Errorf("%s: %w", eStr, err)
	}
	if err := txn.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}
	return nil
}

func (s *pgHistoryStore) Record(ctx context.Context, ns string, state *model.WorkflowState, action model.ProcessHistoryType) error {
	id := common.TrackingID(state.Id)
	trackingId := id.ID()
	if action == model.ProcessHistoryType_processExecute ||
		action == model.ProcessHistoryType_processComplete ||
		action == model.ProcessHistoryType_processAbort {
		trackingId = state.ProcessInstanceId
	}
	e := &model.ProcessHistoryEntry{
		ItemType:      action,
		WorkflowState: state,
	}
	bin, err := proto.Marshal(e)
	if err != nil {
		return fmt.Errorf("marshal history: %w", err)
	}
	_, err = s.conn.Exec(ctx, `
INSERT INTO shar_store.history 
    (
     ns,
     processinstanceid,
     trackingid,
     entrytype,
     elementid,
     compensable,
     compensating,
     state,
     timestamp
     ) 
VALUES ($1, $2, $3, $4, $5, $6, $7, $8,$9)`,
		ns,
		state.ProcessInstanceId,
		trackingId,
		action,
		state.ElementId,
		state.IsCompensable,
		state.Compensation != nil,
		bin,
		state.UnixTimeNano,
	)
	if err != nil {
		return fmt.Errorf("insert history: %w", err)
	}
	return nil
}

func (s *pgHistoryStore) GetItemsForElement(ctx context.Context, ns string, processInstanceId string, elementId string) ([]*model.ProcessHistoryEntry, error) {
	rows, err := s.conn.Query(ctx, `SELECT state FROM shar_store.history WHERE (processinstanceid = $1 AND elementid = $2 AND entrytype = $3 AND ns = $4)`, processInstanceId, elementId, model.ProcessHistoryType_activityExecute, ns)
	if err != nil {
		return nil, fmt.Errorf("get history items: %w", err)
	}
	defer rows.Close()
	items := make([]*model.ProcessHistoryEntry, 0)

	for rows.Next() {
		elem, err := rowToHistoryEntry(rows, 0)
		if err != nil {
			return nil, fmt.Errorf("extract history entry: %w", err)
		}
		items = append(items, elem)
	}
	return items, nil
}
func (s *pgHistoryStore) GetItem(ctx context.Context, ns string, processInstanceID string, trackingID string, historyType model.ProcessHistoryType) (*model.ProcessHistoryEntry, error) {
	rows, err := s.conn.Query(ctx, `SELECT state FROM shar_store.history WHERE (processinstanceid = $1 AND trackingid = $2 AND entrytype = $3 AND ns = $4)`, processInstanceID, trackingID, historyType, ns)
	if err != nil {
		return nil, fmt.Errorf("get history item: %w", err)
	}
	defer rows.Close()
	if !rows.Next() {
		return nil, nil
	}
	ret, err := rowToHistoryEntry(rows, 0)
	if err != nil {
		return nil, fmt.Errorf("extract history entry: %w", err)
	}
	return ret, nil
}

func rowToHistoryEntry(row pgx.Rows, index int) (*model.ProcessHistoryEntry, error) {
	vals, err := row.Values()
	if err != nil {
		return nil, fmt.Errorf("get history item: %w", err)
	}
	entry := vals[index].([]byte)
	ret := &model.ProcessHistoryEntry{}
	if err = proto.Unmarshal(entry, ret); err != nil {
		fmt.Println(entry)
		return nil, fmt.Errorf("unmarshal history entry: %w", err)
	}
	return ret, nil
}

func (s *pgHistoryStore) Get(ctx context.Context, ns string, processInstanceID string) <-chan data.Result[*model.ProcessHistoryEntry] {
	ret := make(chan data.Result[*model.ProcessHistoryEntry])
	go func() {
		defer close(ret)
		rows, err := s.conn.Query(ctx, `SELECT state FROM shar_store.history WHERE processinstanceid = $1 AND ns = $2`, processInstanceID, ns)
		if err != nil {
			ret <- data.Result[*model.ProcessHistoryEntry]{Err: fmt.Errorf("get history items: %w", err)}
			return
		}
		defer rows.Close()
		for rows.Next() {
			elem, err := rowToHistoryEntry(rows, 0)
			if err != nil {
				ret <- data.Result[*model.ProcessHistoryEntry]{Err: fmt.Errorf("extract history entry: %w", err)}
				return
			}
			ret <- data.Result[*model.ProcessHistoryEntry]{Value: elem}
		}
	}()
	return ret
}
func (s *pgHistoryStore) GetCompensable(ctx context.Context, ns string, processInstanceId string) <-chan data.Result[*model.ProcessHistoryEntry] {
	ret := make(chan data.Result[*model.ProcessHistoryEntry])
	go func() {
		defer close(ret)
		rows, err := s.conn.Query(ctx, `
SELECT state FROM shar_store.history 
WHERE processinstanceid = $1 AND compensable = true AND compensating = false AND entrytype = $2 AND ns = $3
ORDER BY timestamp DESC
`, processInstanceId, model.ProcessHistoryType_jobExecute, ns)
		if err != nil {
			ret <- data.Result[*model.ProcessHistoryEntry]{Err: fmt.Errorf("get compensable history items: %w", err)}
			return
		}
		defer rows.Close()
		for rows.Next() {
			elem, err := rowToHistoryEntry(rows, 0)
			if err != nil {
				ret <- data.Result[*model.ProcessHistoryEntry]{Err: fmt.Errorf("extract history entry: %w", err)}
				return
			}
			fmt.Println("Compensable:", elem.ItemType, elem.WorkflowState.ElementId, elem.WorkflowState.ProcessInstanceId, elem.WorkflowState.Id)
			ret <- data.Result[*model.ProcessHistoryEntry]{Value: elem}
		}
	}()
	return ret
}
func (s *pgHistoryStore) GetActiveStates(ctx context.Context, ns string, processInstanceId string) <-chan data.Result[*model.ProcessHistoryEntry] {
	ret := make(chan data.Result[*model.ProcessHistoryEntry])
	go func() {
		defer close(ret)
		rows, err := s.conn.Query(ctx, `
SELECT h1.state 
FROM shar_store.history h1
LEFT JOIN shar_store.history h2 ON h1.processinstanceid = h2.processinstanceid 
    AND h1.trackingid = h2.trackingid 
    AND (
        (h1.entrytype = $3 AND h2.entrytype IN ($5, $6))
        OR 
        (h1.entrytype = $4 AND h2.entrytype IN ($7, $8))
    )
WHERE (h1.entrytype = $3 OR h1.entrytype = $4)
    AND h2.trackingid IS NULL
    AND h1.processinstanceid = $1
	AND h1.ns = $2
ORDER BY h1.timestamp DESC;
`, processInstanceId,
			ns,
			model.ProcessHistoryType_activityExecute,
			model.ProcessHistoryType_jobExecute,
			model.ProcessHistoryType_activityComplete,
			model.ProcessHistoryType_activityAbort,
			model.ProcessHistoryType_jobComplete,
			model.ProcessHistoryType_jobAbort,
		)
		if err != nil {
			ret <- data.Result[*model.ProcessHistoryEntry]{Err: fmt.Errorf("get history items: %w", err)}
			return
		}
		defer rows.Close()
		for rows.Next() {
			elem, err := rowToHistoryEntry(rows, 0)
			if err != nil {
				ret <- data.Result[*model.ProcessHistoryEntry]{Err: fmt.Errorf("extract history entry: %w", err)}
				return
			}
			ret <- data.Result[*model.ProcessHistoryEntry]{Value: elem}
		}
	}()
	return ret
}
