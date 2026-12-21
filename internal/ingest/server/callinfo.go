package server

import "context"

// callInfo carries facts about one call from the handler and the auth
// interceptor out to the metrics and logging interceptors, which wrap them and
// would not otherwise see the tenant or the batch.
type callInfo struct {
	tenant     string
	batchID    string
	samples    int
	logs       int
	rejSamples int
	rejLogs    int
	duplicate  bool
}

type callInfoKey struct{}

func withCallInfo(ctx context.Context) (context.Context, *callInfo) {
	ci := new(callInfo)
	return context.WithValue(ctx, callInfoKey{}, ci), ci
}

// infoFrom returns the call's info. Without the interceptors (a handler called
// directly in a test) it returns a throwaway value.
func infoFrom(ctx context.Context) *callInfo {
	if ci, ok := ctx.Value(callInfoKey{}).(*callInfo); ok {
		return ci
	}
	return new(callInfo)
}
