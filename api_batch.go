package loom

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/google/uuid"
)

func (c *Client) apiEnqueueBatch(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Namespace string `json:"namespace"`
		Commands  []struct {
			Command string          `json:"command"`
			Body    json.RawMessage `json:"body"`
		} `json:"commands"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	if body.Namespace == "" || len(body.Commands) == 0 {
		apiError(w, http.StatusBadRequest, "namespace and commands are required")
		return
	}
	cmds := make([]Command, 0, len(body.Commands))
	for i, item := range body.Commands {
		var cmd Command
		var err error
		if c.reg.ledgerForCommand(item.Command) != nil {
			cmd, err = c.LedgerGateway().Command(r.Context(), item.Command, item.Body)
		} else {
			cmd, err = c.decodeCommand(item.Command, item.Body)
		}
		if err != nil {
			apiFailItem(w, r, i, err)
			return
		}
		cmds = append(cmds, cmd)
	}
	id, err := c.EnqueueBatch(r.Context(), body.Namespace, cmds)
	if err != nil {
		apiFail(w, r, http.StatusUnprocessableEntity, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"id": id, "total": len(cmds)})
}

func (c *Client) apiGetBatch(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		apiError(w, http.StatusBadRequest, "bad id")
		return
	}
	b, err := c.GetBatch(r.Context(), id)
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if b == nil {
		apiError(w, http.StatusNotFound, "not found")
		return
	}
	writeJSON(w, http.StatusOK, b)
}

func (c *Client) apiBatchFailures(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		apiError(w, http.StatusBadRequest, "bad id")
		return
	}
	failures, err := c.BatchFailures(r.Context(), id)
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	for i := range failures {
		failures[i].Command = c.reg.outsideCommand(failures[i].CommandType, failures[i].Command)
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": orEmpty(failures)})
}

func (c *Client) apiBatchStream(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		apiError(w, http.StatusBadRequest, "bad id")
		return
	}
	sse, streamErr := newSSE(w)
	if streamErr != nil {
		if errors.Is(streamErr, errStreamingUnsupported) {
			apiError(w, http.StatusInternalServerError, "streaming unsupported")
		}
		return // a failed initial flush has already committed the headers
	}
	var last []byte
	c.streamLoop(r.Context(), sse, func() error {
		b, err := c.GetBatch(r.Context(), id)
		if err != nil || b == nil {
			return err
		}
		raw, err := json.Marshal(b)
		if err != nil {
			return err
		}
		if bytes.Equal(raw, last) {
			return nil
		}
		last = raw
		return sse.event("", "progress", json.RawMessage(raw))
	})
}
