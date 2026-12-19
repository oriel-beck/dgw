package control

import (
	"context"
	"errors"
	"time"
)

// reshard answers a reshard request: the bot asks for its shard count to
// double, as an operator does with "dgw shards double".
func (s *Server) reshard(ctx context.Context) (Reply, *rejection) {
	if s.cfg.Reshard == nil {
		return Reply{}, reject(CodeBadRequest, "resharding is not available")
	}
	res, err := s.cfg.Reshard(ctx)
	var refused *ReshardRefused
	switch {
	case errors.As(err, &refused):
		return Reply{}, reject(CodeReshardRefused, "%s", refused.Reason)
	case err != nil:
		rej := reject(CodeUnavailable, "the shard count cannot double right now: %v", err)
		rej.retryAfter = time.Minute
		return Reply{}, rej
	}
	s.log.Info("the bot asked to double its shard count", "from", res.From, "to", res.To, "doubling", res.Doubling)
	return Reply{Status: StatusOK, Reshard: &res, Queues: []string{}, Partitions: []int{},
		MissingIntents: []string{}, BlockedIntents: []string{}}, nil
}
