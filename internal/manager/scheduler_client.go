package manager

import (
	"context"
	"net/http"

	"github.com/koreychenko/agentmgr/internal/protocol"
)

func (c *Client) ScheduleTask(ctx context.Context, in protocol.ScheduleTaskRequest) (out protocol.Schedule, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/scheduler/schedule_task", in, &out)
	return
}

func (c *Client) ListSchedules(ctx context.Context) (out protocol.Schedules, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/scheduler/list_schedules", struct{}{}, &out)
	return
}

func (c *Client) GetSchedule(ctx context.Context, in protocol.ScheduleRequest) (out protocol.Schedule, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/scheduler/get_schedule", in, &out)
	return
}

func (c *Client) EditSchedule(ctx context.Context, in protocol.EditScheduleRequest) (out protocol.Schedule, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/scheduler/edit_schedule", in, &out)
	return
}

func (c *Client) PauseSchedule(ctx context.Context, in protocol.PauseScheduleRequest) (out protocol.Schedule, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/scheduler/pause_schedule", in, &out)
	return
}

func (c *Client) ListScheduledRuns(ctx context.Context, in protocol.ListScheduledRunsRequest) (out protocol.ScheduledRuns, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/scheduler/list_scheduled_runs", in, &out)
	return
}

func (c *Client) GetScheduledRun(ctx context.Context, in protocol.ScheduledRunRequest) (out protocol.ScheduledRun, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/scheduler/get_scheduled_run", in, &out)
	return
}

func (c *Client) EditScheduledRun(ctx context.Context, in protocol.EditScheduledRunRequest) (out protocol.ScheduledRun, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/scheduler/edit_scheduled_run", in, &out)
	return
}

func (c *Client) RescheduleRun(ctx context.Context, in protocol.RescheduleRunRequest) (out protocol.ScheduledRun, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/scheduler/reschedule_run", in, &out)
	return
}

func (c *Client) CancelScheduledRun(ctx context.Context, in protocol.CancelScheduledRunRequest) (out protocol.ScheduledRun, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/scheduler/cancel_scheduled_run", in, &out)
	return
}

// BindSchedule records where this controller's scheduled attempts run: its
// own harness, in fresh saved sessions in b.Cwd. Rebinding updates the
// location; the harness of a controller never changes.
func (c *Client) BindSchedule(ctx context.Context, b protocol.ScheduleBinding) error {
	return c.do(ctx, http.MethodPost, "/v1/scheduler/bind", b, &protocol.OK{})
}

// TakeNotice consumes this controller's oldest undelivered result notice, with
// Text and Error bounded. It is consumed before the response is sent, so never
// retry an uncertain call: get_scheduled_result still has the full result.
// The zero value means there is none.
func (c *Client) TakeNotice(ctx context.Context) (out protocol.ScheduledResult, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/scheduler/take_notice", struct{}{}, &out)
	return
}

func (c *Client) GetScheduledResult(ctx context.Context, in protocol.ScheduledRunRequest) (out protocol.ScheduledResult, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/scheduler/get_scheduled_result", in, &out)
	return
}
