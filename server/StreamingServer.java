package server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.concurrent.Executors;

public class StreamingServer {

    public static void main(String[] args) throws Exception {
        int port = 8080;
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);

        // Endpoint: /v1/buckets/ip-iwit-controls?watch=true
        server.createContext("/v1/buckets/ip-iwit-controls", new WatchHandler());
        server.setExecutor(Executors.newCachedThreadPool());

        System.out.println("Starting Config Streaming server on:");
        System.out.println("  http://localhost:" + port + "/v1/buckets/ip-iwit-controls?watch=true");

        server.start();
    }

    static class WatchHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }

            String query = exchange.getRequestURI().getQuery();
            boolean watch = "watch=true".equals(query);

            if (!watch) {
                String body = "{\"error\":\"watch param missing\"}\n";
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                // Fixed length response
                exchange.sendResponseHeaders(400, body.getBytes("UTF-8").length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(body.getBytes("UTF-8"));
                }
                return;
            }

            System.out.println("Client connected with watch=true. Starting long-lived stream...");

            // This makes the JDK HttpServer use "Transfer-Encoding: chunked"
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, 0); // 0 => unknown length => chunked

            OutputStream os = exchange.getResponseBody();

            try {
                int version = 1;

                // Simulate a config bucket that keeps sending updates.
                // You can increase this to keep it open for even longer.
                while (version <= 1000) {
                    String json = String.format(
                        "{\"bucket\":\"ip-iwit-controls\",\"version\":%d,\"updatedAt\":\"%s\"}\n",
                        version,
                        Instant.now().toString()
                    );

                    os.write(json.getBytes("UTF-8"));
                    os.flush();

                    System.out.println("Sent config update version=" + version);

                    version++;

                    // Wait before sending next "chunk"
                    try {
                        Thread.sleep(3000L); // 3 seconds
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }

                System.out.println("Finished sending updates, closing stream.");
            } finally {
                os.close(); // This ends the chunked response
            }
        }
    }
}
