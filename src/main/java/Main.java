import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

public class Main {
  public static void main(String[] args) throws IOException {
    System.out.println("Logs from your program will appear here!");
    try (ServerSocket serverSocket = new ServerSocket(6379)) {
      while (true) {
        Socket clientSocket = serverSocket.accept();
        new Thread(() -> handleClient(clientSocket)).start();
      }
    }
  }

  private static void handleClient(Socket clientSocket) {
    try (Socket socket = clientSocket) {
      InputStream inputStream = socket.getInputStream();
      OutputStream outputStream = socket.getOutputStream();
      byte[] buffer = new byte[1024];
      byte[] pongResponse = "+PONG\r\n".getBytes(StandardCharsets.UTF_8);
      int bytesRead;
      while ((bytesRead = inputStream.read(buffer)) != -1) {
        outputStream.write(pongResponse);
        outputStream.flush();
      }
    } catch (IOException e) {
      System.err.println("Failed to handle client connection: " + e.getMessage());
    }
  }
}
