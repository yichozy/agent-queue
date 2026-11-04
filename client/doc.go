// Package client provides a resumable subscriber for the agentqueue.v1
// QueueService.
//
// The generated Connect client is convenient but stateless: a dropped stream
// leaves callers to rebuild the resume point, re-dial, and re-subscribe
// themselves. Subscriber does that bookkeeping:
//
//   - it tracks the last offset handed to the application handler and
//     reconnects with from_offset = lastDelivered+1, so tokens are neither
//     duplicated nor skipped across reconnects;
//   - it keeps a stable ConsumerID on every Subscribe call and acknowledges
//     successfully handled batches, so the server can resume from its own
//     acknowledgement state after a process restart;
//   - it distinguishes transient failures (abrupt EOF, network errors,
//     Unavailable, DeadlineExceeded, ...) from permanent ones (InvalidArgument,
//     NotFound, PermissionDenied, ...) and only retries the former, with capped
//     exponential backoff and jitter;
//   - it reconciles the local cursor with the server's SubscribeOpened
//     resume_from (trimming, server-side ack state, restarts) and surfaces the
//     stream's control events through optional callbacks.
//
// A minimal consumer looks like this:
//
//	cc := client.Dial(http.DefaultClient, "http://127.0.0.1:9090")
//	sub := client.NewSubscriber(client.NewAPI(cc), client.Config{
//		Channel:    "completions",
//		ConsumerID: "worker-1",
//	})
//	err := sub.Run(ctx, func(ctx context.Context, tokens []*v1.Token) error {
//		for _, tok := range tokens {
//			fmt.Print(string(tok.GetPayload()))
//		}
//		return nil
//	})
//
// Callbacks (OnOpened, OnCursorExpired, OnReconnect, OnHeartbeat) make it easy
// to surface connection state in a user interface or log stream.
//
// Subscriber is not safe for concurrent use: Run must be called from a single
// goroutine, and handlers and callbacks are invoked synchronously on that
// goroutine.
package client
