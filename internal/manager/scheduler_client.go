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

func (c *Client) GetScheduledResult(ctx context.Context, in protocol.ScheduledRunRequest) (out protocol.ScheduledResult, err error) {
	err = c.do(ctx, http.MethodPost, "/v1/scheduler/get_scheduled_result", in, &out)
	return
}
