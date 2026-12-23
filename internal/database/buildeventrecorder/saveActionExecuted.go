package buildeventrecorder

import (
	"context"
	"database/sql"
	"reflect"

	bes "github.com/bazelbuild/bazel/src/main/java/com/google/devtools/build/lib/buildeventstream/proto"
	"github.com/bazelbuild/bazel/src/main/protobuf"
	"github.com/buildbarn/bb-portal/ent/gen/ent"
	"github.com/buildbarn/bb-portal/ent/gen/ent/bazelinvocation"
	"github.com/buildbarn/bb-portal/ent/gen/ent/configuration"
	"github.com/buildbarn/bb-portal/internal/database"
	"github.com/buildbarn/bb-portal/pkg/invocation/files"
	"github.com/buildbarn/bb-portal/pkg/proto/configuration/bb_portal"
	"github.com/buildbarn/bb-storage/pkg/util"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func getErrorCodeFromFailureDetail(failureDetail *protobuf.FailureDetail) string {
	if failureDetail == nil || failureDetail.Category == nil {
		return ""
	}
	detailValue := reflect.ValueOf(failureDetail.Category)
	if detailValue.Kind() == reflect.Ptr {
		detailValue = detailValue.Elem()
	}
	if detailValue.Kind() != reflect.Struct {
		return ""
	}

	for i := 0; i < detailValue.NumField(); i++ {
		fieldValue := detailValue.Field(i)
		if fieldValue.Kind() != reflect.Ptr {
			continue
		}

		method := fieldValue.MethodByName("GetCode")
		if !method.IsValid() {
			continue
		}

		result := method.Call(nil)
		if len(result) == 0 {
			continue
		}

		stringer := result[0].MethodByName("String")
		if !stringer.IsValid() {
			continue
		}
		return stringer.Call(nil)[0].String()
	}
	return ""
}

// actionInsertChunkSize is the number of actions inserted by one
// statement. An action has fewer than twenty columns, which keeps a
// statement well below the 65535 parameters PostgreSQL accepts.
const actionInsertChunkSize = 1000

func filterActionBatch(batch []BuildEventWithInfo) (filtered, rest []BuildEventWithInfo) {
	for _, x := range batch {
		switch x.Event.GetId().GetId().(type) {
		case *bes.BuildEventId_ActionCompleted:
			filtered = append(filtered, x)
		default:
			rest = append(rest, x)
		}
	}
	return filtered, rest
}

// savesSuccessfulActions reports whether actions that succeeded are saved
// as well as those that failed.
func (r *buildEventRecorder) savesSuccessfulActions() bool {
	_, ok := r.saveDataLevel.GetLevel().(*bb_portal.BuildEventStreamService_SaveDataLevel_BasicTargetAndAction)
	return ok
}

// saveActionBatch saves the ActionExecuted events of a batch with one
// insert per actionInsertChunkSize actions. Failed actions are always
// saved. Successful actions are only saved at the save data level that
// asks for them, as a large build publishes one event per action when run
// with --build_event_publish_all_actions.
func (r *buildEventRecorder) saveActionBatch(ctx context.Context, batch []BuildEventWithInfo) error {
	if len(batch) == 0 {
		return nil
	}

	ctx, span := r.tracer.Start(
		ctx,
		"BuildEventRecorder.saveActionBatch",
		trace.WithAttributes(
			attribute.Int("batch_size", len(batch)),
			attribute.String("invocation.id", r.InvocationID),
			attribute.String("invocation.instance_name", r.InstanceName),
		),
	)
	defer span.End()

	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return util.StatusWrap(err, "Failed to start transaction")
	}
	defer func() { tx.Rollback() }()
	row, err := tx.Sqlc().LockBazelInvocationCompletion(ctx, r.InvocationDbID)
	if err != nil {
		return util.StatusWrap(err, "Failed to lock bep completed for invocation")
	}
	if row.BepCompleted {
		return status.Error(codes.FailedPrecondition, "Attempted to save actions for an invocation but the invocation was already completed.")
	}

	saveSuccessful := r.savesSuccessfulActions()
	var kept []*bes.BuildEvent
	for _, x := range batch {
		actionExecuted := x.Event.GetAction()
		actionCompletedID := x.Event.GetId().GetActionCompleted()
		if actionExecuted == nil || actionCompletedID.GetLabel() == "" {
			continue
		}
		// If successful actions become saved at every level, some of the
		// text in the frontend needs to be updated as well.
		if actionExecuted.Success && !saveSuccessful {
			continue
		}
		kept = append(kept, x.Event)
	}

	if len(kept) > 0 {
		// One query for the configurations of the invocation, instead of
		// one per action.
		configurations, err := tx.Ent().Configuration.Query().
			Where(configuration.HasBazelInvocationWith(bazelinvocation.ID(r.InvocationDbID))).
			All(ctx)
		if err != nil {
			return util.StatusWrap(err, "Failed to query the configurations of the invocation")
		}
		configDbIDs := make(map[string]int64, len(configurations))
		for _, c := range configurations {
			configDbIDs[c.ConfigurationID] = c.ID
		}

		creates := make([]*ent.ActionCreate, 0, len(kept))
		for _, buildEvent := range kept {
			create, err := r.createAction(ctx, tx, buildEvent.GetAction(), buildEvent.GetId().GetActionCompleted(), configDbIDs)
			if err != nil {
				return err
			}
			if create != nil {
				creates = append(creates, create)
			}
		}
		for start := 0; start < len(creates); start += actionInsertChunkSize {
			end := min(start+actionInsertChunkSize, len(creates))
			if err := tx.Ent().Action.CreateBulk(creates[start:end]...).Exec(ctx); err != nil {
				return util.StatusWrap(err, "Failed to bulk insert actions")
			}
		}
	}

	if err := r.saveHandledEventsForBatch(ctx, batch, tx); err != nil {
		return util.StatusWrap(err, "Failed to bulk insert event metadata")
	}
	if err = tx.Commit(); err != nil {
		return util.StatusWrap(err, "Failed to commit batch of action events")
	}
	return nil
}

func (r *buildEventRecorder) createAction(ctx context.Context, tx database.Handle, actionExecuted *bes.ActionExecuted, actionCompletedID *bes.BuildEventId_ActionCompletedId, configDbIDs map[string]int64) (*ent.ActionCreate, error) {
	create := tx.Ent().Action.Create().
		SetBazelInvocationID(r.InvocationDbID).
		SetLabel(actionCompletedID.Label).
		SetSuccess(actionExecuted.Success).
		SetExitCode(actionExecuted.ExitCode).
		SetCommandLine(actionExecuted.CommandLine)

	if configID := actionCompletedID.Configuration.GetId(); configID != "" {
		// Bazel names configurations it never announces, e.g. "system".
		// An action needs a configuration to be saved, so such an action
		// is left out instead of failing the whole batch.
		configDbID, ok := configDbIDs[configID]
		if !ok {
			return nil, nil
		}
		create.SetConfigurationID(configDbID)
	}
	if actionExecuted.Type != "" {
		create.SetType(actionExecuted.Type)
	}
	if failureMessage := actionExecuted.GetFailureDetail().GetMessage(); failureMessage != "" {
		create.SetFailureMessage(failureMessage)
	}
	if failureCode := getErrorCodeFromFailureDetail(actionExecuted.GetFailureDetail()); failureCode != "" {
		create.SetFailureCode(failureCode)
	}
	if actionExecuted.StartTime != nil {
		create.SetStartTime(actionExecuted.StartTime.AsTime())
	}
	if actionExecuted.EndTime != nil {
		create.SetEndTime(actionExecuted.EndTime.AsTime())
	}
	if file := actionExecuted.GetStdout(); file != nil {
		if parsedFile := files.ParseBepFile(file); parsedFile != nil {
			fileDbID, err := SaveSingleFile(ctx, tx, r.InstanceNameDbID, *parsedFile)
			if err != nil {
				return nil, util.StatusWrap(err, "Failed to save stdout to database")
			}
			create.SetStdoutID(fileDbID)
		}
	}
	if file := actionExecuted.GetStderr(); file != nil {
		if parsedFile := files.ParseBepFile(file); parsedFile != nil {
			fileDbID, err := SaveSingleFile(ctx, tx, r.InstanceNameDbID, *parsedFile)
			if err != nil {
				return nil, util.StatusWrap(err, "Failed to save stderr to database")
			}
			create.SetStderrID(fileDbID)
		}
	}
	return create, nil
}
