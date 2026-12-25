package main

import (
	"os"
	"testing"

	waLog "go.mau.fi/whatsmeow/util/log"
)

// TestEmbedderOffline loads the real model with Hugging Face unreachable
// (HF_ENDPOINT points at a closed port), as on a start during an internet
// outage. It needs the model already in the local cache. Opt-in, like
// TestEmbedderMemory, because it loads the real model.
func TestEmbedderOffline(t *testing.T) {
	if os.Getenv("EMB_OFFLINE_TEST") != "1" {
		t.Skip("set EMB_OFFLINE_TEST=1 to run")
	}
	if logger == nil {
		logger = waLog.Stdout("Test", "INFO", true)
	}
	t.Setenv("HF_ENDPOINT", "http://127.0.0.1:9")
	e, err := NewEmbedder("", "")
	if err != nil {
		t.Fatalf("NewEmbedder offline: %v", err)
	}
	defer e.Close()
	vecs, err := e.EmbedBatch([]string{"teste offline"})
	if err != nil || len(vecs) != 1 || len(vecs[0]) == 0 {
		t.Fatalf("embed offline: %v (%d vectors)", err, len(vecs))
	}
}
