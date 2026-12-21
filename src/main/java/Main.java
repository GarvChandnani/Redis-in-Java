import java.io.IOException;
import java.net.ServerSocket;

public class Main {
  public static void main(String[] args) throws IOException {
    System.out.println("Logs from your program will appear here!");
    try (ServerSocket serverSocket = new ServerSocket(6379)) {
      while (true) {
        serverSocket.accept().close();
      }
    }
  }
}
