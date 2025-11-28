package main

import (
	"io"
	"log"
	"net/http"
	"time"
)

// This function runs in the background.
// It connects to the Java streaming server and keeps reading chunks,
// logging them as they arrive.
func startStreamingInBackground(firstChunkCh chan<- error) {
	// The URL of the server that provides the chunked response.
	serverURL := "http://localhost:8080/v1/buckets/ip-iwit-controls?watch=true"

	log.Println("[stream] Connecting to streaming server:", serverURL)

	// IMPORTANT: Do NOT use the handler's request context here.
	// We want this to live independently of /fetch-stream’s HTTP request.
	resp, err := http.Get(serverURL)
	if err != nil {
		log.Printf("[stream] Error connecting to streaming server: %v", err)
		// Inform the handler that we failed before first chunk.
		firstChunkCh <- err
		return
	}

	log.Printf("[stream] Connected to streaming server, status=%s", resp.Status)
	defer resp.Body.Close()

	buf := make([]byte, 4096)
	gotFirstChunk := false

	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			log.Printf("[stream] Received chunk: %s", string(chunk))

			// Notify the handler once, when the first chunk is received.
			if !gotFirstChunk {
				gotFirstChunk = true
				firstChunkCh <- nil
			}
		}

		if err != nil {
			if err == io.EOF {
				log.Println("[stream] Upstream server closed the stream (EOF).")
			} else {
				log.Printf("[stream] Error reading from upstream server: %v", err)
			}
			// If we *never* got a chunk, tell the handler this is a failure.
			if !gotFirstChunk {
				firstChunkCh <- err
			}
			return
		}
	}
}

func fetchAndStreamHandler(w http.ResponseWriter, r *http.Request) {
	log.Println("[handler] /fetch-stream called. Starting background stream...")

	// Channel used to know when the first chunk is received (or an error happens).
	firstChunkCh := make(chan error, 1)

	// Start the streaming logic in a separate goroutine.
	go startStreamingInBackground(firstChunkCh)

	// Wait until:
	//   - we get the first chunk (success), or
	//   - we get an error, or
	//   - we timeout waiting for the first chunk.
	select {
	case err := <-firstChunkCh:
		if err != nil {
			log.Printf("[handler] Failed to start stream or receive first chunk: %v", err)
			http.Error(w, "Failed to start config stream", http.StatusBadGateway)
			return
		}

		// First chunk received successfully.
		// Now we respond immediately to the caller and RETURN.
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"streaming-started"}` + "\n"))

		log.Println("[handler] Responded to caller. Streaming continues in background...")

	case <-time.After(10 * time.Second):
		// We didn't get a first chunk in time.
		log.Println("[handler] Timed out waiting for first chunk from streaming server.")
		http.Error(w, "Timed out waiting for streaming server", http.StatusGatewayTimeout)
	}
}

func main() {
	http.HandleFunc("/fetch-stream", fetchAndStreamHandler)

	port := ":8090"
	log.Printf("Starting client server on http://localhost%s\n", port)
	log.Println("Make sure the streaming server is running on port 8080.")
	log.Println("Call: curl -v http://localhost:8090/fetch-stream")

	if err := http.ListenAndServe(port, nil); err != nil {
		log.Fatalf("Client server failed to start: %v", err)
	}
}
