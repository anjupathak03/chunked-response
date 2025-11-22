package server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;


public class StreamingServer {

    public static void main(String[] args) throws Exception {
        int port = 8080;
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);

        server.createContext("/stream", new StreamHandler());
        server.setExecutor(null); // default executor

        System.out.println("Starting Java streaming server on http://localhost:" + port + "/stream");
        System.out.println("Test with: curl -v http://localhost:8080/stream");

        server.start();
    }

    static class StreamHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }

            System.out.println("Client connected. Starting stream...");

            // Set headers (DO NOT set Transfer-Encoding yourself;
            // HttpServer will add 'Transfer-Encoding: chunked' automatically
            // when response length is 0 below).
            exchange.getResponseHeaders().add("Content-Type", "text/plain; charset=utf-8");
            exchange.getResponseHeaders().add("X-Content-Type-Options", "nosniff");

            // responseLength = 0 -> HttpServer uses chunked Transfer-Encoding for HTTP/1.1
            exchange.sendResponseHeaders(200, 0);

            try (OutputStream os = exchange.getResponseBody()) {
                // --- Phase 1: initial packets ---
                for (int i = 1; i <= 3; i++) {
                    String msg = "Sending initial data packet " + i + "...\n";
                    System.out.print("[SERVER] " + msg);
                    os.write(msg.getBytes());
                    os.flush();
                    sleepSilently(500);
                }

                // --- Phase 2: pause ---
                String pauseMsg = "\n--- Server is pausing for 5 seconds ---\n";
                System.out.print("[SERVER] " + pauseMsg);
                os.write(pauseMsg.getBytes());
                os.flush();
                sleepSilently(5000);

                // --- Phase 3: resume + more packets ---
                String resumeMsg = "\n--- Server is resuming stream ---\n";
                System.out.print("[SERVER] " + resumeMsg);
                os.write(resumeMsg.getBytes());
                os.flush();

                for (int i = 4; i <= 6; i++) {
                    String msg = "Sending final data packet " + i + "...\n";
                    System.out.print("[SERVER] " + msg);
                    os.write(msg.getBytes());
                    os.flush();
                    sleepSilently(500);
                }

                // --- Phase 4: finish ---
                String endMsg = "\n--- All data sent. Goodbye! ---\n";
                System.out.print("[SERVER] " + endMsg);
                os.write(endMsg.getBytes());
                os.flush();
                System.out.println("Stream finished. Closing connection.");
            }
        }

        private void sleepSilently(long millis) {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
