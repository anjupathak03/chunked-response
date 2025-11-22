package main

import (
	"io"
	"log"
	"net/http"
)

// fetchAndStreamHandler connects to the streaming server, waits for the entire
// response, and then sends the complete response to the original caller.
func fetchAndStreamHandler(w http.ResponseWriter, r *http.Request) {
	log.Println("Client received a request. Connecting to the streaming server...")

	// The URL of the server that provides the chunked response.
	serverURL := "http://localhost:8080/stream"

	// Make a GET request to the streaming server.
	resp, err := http.Get(serverURL)
	if err != nil {
		log.Printf("Error connecting to the streaming server: %v", err)
		http.Error(w, "Could not connect to the streaming server", http.StatusServiceUnavailable)
		return
	}
	defer resp.Body.Close()

	// Read the *entire* response body from the streaming server.
	// This call will block until the upstream server has finished its stream.
	log.Println("Waiting for the full response from the server...")
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		log.Printf("Error reading entire stream from server: %v", err)
		http.Error(w, "Failed to read data from the streaming server", http.StatusInternalServerError)
		return
	}
	log.Printf("Successfully received the complete response from the server.")

	// Set the headers for the response we'll send back.
	// Go will automatically set the Content-Length header since we are writing the whole body at once.
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")

	// Write the complete body to the response. The response is sent when the handler returns.
	if _, err := w.Write(body); err != nil {
		log.Printf("Error writing buffered response to caller: %v", err)
	}

	log.Println("Sent the complete buffered response to the caller.")
}

func main() {
	// Register our handler for the "/fetch-stream" endpoint.
	http.HandleFunc("/fetch-stream", fetchAndStreamHandler)

	// Start the client's server on a different port (e.g., 8090).
	port := ":8090"
	log.Printf("Starting client server on http://localhost%s\n", port)
	log.Println("Make sure the original server is running on port 8080.")
	log.Println("Use 'curl http://localhost:8090/fetch-stream' to test.")
	log.Println("Note: curl will now wait for the full response before printing anything.")

	if err := http.ListenAndServe(port, nil); err != nil {
		log.Fatalf("Client server failed to start: %v", err)
	}
}
