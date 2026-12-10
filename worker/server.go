package worker

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/asticode/go-astibob"
	"github.com/asticode/go-astikit"
	"github.com/julienschmidt/httprouter"
)

func (w *Worker) Serve() {
	// Create router
	r := httprouter.New()

	// Add routes
	r.GET("/api/ok", w.ok)
	r.POST("/api/messages", w.handleWorkerMessage)

	// Loop through runnables
	w.mr.Lock()
	for _, rn := range w.rs {
		// Not operatable
		o, ok := rn.(astibob.Operatable)
		if !ok {
			continue
		}

		// Add routes
		for p, rs := range o.Routes() {
			for m, h := range rs {
				r.Handle(m, fmt.Sprintf("/runnables/%s/routes%s", rn.Metadata().Name, p), h)
			}
		}

		// Add templates
		for n, c := range o.Templates() {
			r.GET(fmt.Sprintf("/runnables/%s/templates%s", rn.Metadata().Name, n), w.template(c))
		}
	}
	w.mr.Unlock()

	// Chain middlewares
	h := astikit.ChainHTTPMiddlewaresWithPrefix(r, []string{"/api/"}, astikit.HTTPMiddlewareContentType("application/json"))

	// Serve
	astikit.ServeHTTP(w.w, astikit.ServeHTTPOptions{
		Addr:    w.o.Server.Addr,
		Handler: h,
	})
}

func (w *Worker) ok(rw http.ResponseWriter, r *http.Request, p httprouter.Params) {}

func (w *Worker) handleWorkerMessage(rw http.ResponseWriter, r *http.Request, p httprouter.Params) {
	// Unmarshal
	var m astibob.Message
	if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
		astibob.WriteHTTPError(w.l, rw, http.StatusInternalServerError, fmt.Errorf("worker: unmarshaling failed: %w", err))
		return
	}

	// Idempotency boundary: retries of the same logical delivery carry the
	// same DeliveryID. A duplicate is acknowledged with 200 (so the sender
	// stops retrying) but is never dispatched to a runnable again, guaranteeing
	// the message is executed at most once despite ambiguous responses.
	if m.DeliveryID != "" && !w.dd.Remember(m.DeliveryID) {
		w.l.Debugf("worker: ignoring duplicate delivery %s for message %s", m.DeliveryID, m.Name)
		rw.WriteHeader(http.StatusOK)
		return
	}

	// Log
	w.l.Debugf("worker: handling worker message %s", m.Name)

	// Dispatch
	w.d.Dispatch(&m)

	// The message has been accepted into the local dispatcher. A 200 tells the
	// sender the delivery was confirmed; execution results still flow
	// asynchronously through the existing runnable.done flow.
	rw.WriteHeader(http.StatusOK)
}

func (w *Worker) template(c []byte) httprouter.Handle {
	return func(rw http.ResponseWriter, req *http.Request, p httprouter.Params) {
		// Write
		if _, err := rw.Write(c); err != nil {
			rw.WriteHeader(http.StatusInternalServerError)
			w.l.Error(fmt.Errorf("worker: writing template %s failed: %w", req.URL.Path, err))
			return
		}
	}
}
