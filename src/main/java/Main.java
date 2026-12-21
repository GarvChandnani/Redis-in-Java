import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class Main {
  private static final Map<ByteArrayKey, StoredValue> STORE = new ConcurrentHashMap<>();
  private static final Map<ByteArrayKey, List<byte[]>> LISTS = new ConcurrentHashMap<>();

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
      List<byte[]> command;
      while ((command = readCommand(inputStream)) != null) {
        writeResponse(command, outputStream);
        outputStream.flush();
      }
    } catch (IOException e) {
      System.err.println("Failed to handle client connection: " + e.getMessage());
    }
  }

  private static List<byte[]> readCommand(InputStream inputStream) throws IOException {
    int marker = inputStream.read();
    if (marker == -1) {
      return null;
    }
    if (marker != '*') {
      throw new IOException("Expected a RESP array");
    }

    int argumentCount = readInteger(inputStream);
    if (argumentCount < 1) {
      throw new IOException("RESP command array must contain at least one argument");
    }

    List<byte[]> arguments = new ArrayList<>(argumentCount);
    for (int i = 0; i < argumentCount; i++) {
      if (inputStream.read() != '$') {
        throw new IOException("Expected a RESP bulk string");
      }
      int length = readInteger(inputStream);
      if (length < 0) {
        throw new IOException("RESP command arguments cannot be null");
      }

      byte[] argument = inputStream.readNBytes(length);
      if (argument.length != length) {
        throw new EOFException("Incomplete RESP bulk string");
      }
      expectCrlf(inputStream);
      arguments.add(argument);
    }
    return arguments;
  }

  private static int readInteger(InputStream inputStream) throws IOException {
    String line = readLine(inputStream);
    try {
      return Integer.parseInt(line);
    } catch (NumberFormatException e) {
      throw new IOException("Invalid RESP integer: " + line, e);
    }
  }

  private static String readLine(InputStream inputStream) throws IOException {
    ByteArrayOutputStream line = new ByteArrayOutputStream();
    while (true) {
      int value = inputStream.read();
      if (value == -1) {
        throw new EOFException("Incomplete RESP line");
      }
      if (value == '\r') {
        if (inputStream.read() != '\n') {
          throw new IOException("RESP line must end with CRLF");
        }
        return new String(line.toByteArray(), StandardCharsets.US_ASCII);
      }
      line.write(value);
    }
  }

  private static void expectCrlf(InputStream inputStream) throws IOException {
    if (inputStream.read() != '\r' || inputStream.read() != '\n') {
      throw new IOException("RESP bulk string must end with CRLF");
    }
  }

  private static void writeResponse(List<byte[]> arguments, OutputStream outputStream)
      throws IOException {
    String command = new String(arguments.get(0), StandardCharsets.US_ASCII)
        .toUpperCase(Locale.ROOT);

    if ("PING".equals(command) && arguments.size() == 1) {
      outputStream.write("+PONG\r\n".getBytes(StandardCharsets.US_ASCII));
    } else if ("ECHO".equals(command) && arguments.size() == 2) {
      writeBulkString(arguments.get(1), outputStream);
    } else if ("SET".equals(command)) {
      writeSetResponse(arguments, outputStream);
    } else if ("GET".equals(command) && arguments.size() == 2) {
      ByteArrayKey key = new ByteArrayKey(arguments.get(1));
      StoredValue storedValue = STORE.get(key);
      if (storedValue == null || storedValue.isExpired(System.nanoTime())) {
        if (storedValue != null) {
          STORE.remove(key, storedValue);
        }
        outputStream.write("$-1\r\n".getBytes(StandardCharsets.US_ASCII));
      } else {
        writeBulkString(storedValue.value, outputStream);
      }
    } else if ("RPUSH".equals(command)) {
      writePushResponse(arguments, outputStream, false);
    } else if ("LPUSH".equals(command)) {
      writePushResponse(arguments, outputStream, true);
    } else if ("LRANGE".equals(command) && arguments.size() == 4) {
      writeLrangeResponse(arguments, outputStream);
    } else if ("LLEN".equals(command) && arguments.size() == 2) {
      List<byte[]> list = snapshotList(new ByteArrayKey(arguments.get(1)));
      outputStream.write((":" + (list == null ? 0 : list.size()) + "\r\n")
          .getBytes(StandardCharsets.US_ASCII));
    } else if ("LPOP".equals(command)
        && (arguments.size() == 2 || arguments.size() == 3)) {
      writeLpopResponse(arguments, outputStream);
    } else if ("PING".equals(command)) {
      writeError("wrong number of arguments for 'ping' command", outputStream);
    } else if ("ECHO".equals(command)) {
      writeError("wrong number of arguments for 'echo' command", outputStream);
    } else if ("GET".equals(command)) {
      writeError("wrong number of arguments for 'get' command", outputStream);
    } else if ("LRANGE".equals(command)) {
      writeError("wrong number of arguments for 'lrange' command", outputStream);
    } else if ("LLEN".equals(command)) {
      writeError("wrong number of arguments for 'llen' command", outputStream);
    } else if ("LPOP".equals(command)) {
      writeError("wrong number of arguments for 'lpop' command", outputStream);
    } else {
      writeError("unknown command '" + command.toLowerCase(Locale.ROOT) + "'", outputStream);
    }
  }

  private static void writeLpopResponse(List<byte[]> arguments, OutputStream outputStream)
      throws IOException {
    boolean returnArray = arguments.size() == 3;
    long requestedCount = 1;
    if (returnArray) {
      try {
        requestedCount = Long.parseLong(new String(arguments.get(2), StandardCharsets.US_ASCII));
      } catch (NumberFormatException e) {
        writeError("value is not an integer or out of range", outputStream);
        return;
      }
      if (requestedCount < 0) {
        writeError("value is not an integer or out of range", outputStream);
        return;
      }
    }
    long countToPop = requestedCount;

    ByteArrayKey key = new ByteArrayKey(arguments.get(1));
    AtomicReference<List<byte[]>> poppedValues = new AtomicReference<>(new ArrayList<>());
    LISTS.computeIfPresent(key, (ignored, list) -> {
      int count = (int) Math.min(countToPop, list.size());
      List<byte[]> removed = new ArrayList<>(count);
      for (int i = 0; i < count; i++) {
        removed.add(list.remove(0));
      }
      poppedValues.set(removed);
      return list.isEmpty() ? null : list;
    });

    List<byte[]> removed = poppedValues.get();
    if (returnArray) {
      outputStream.write(("*" + removed.size() + "\r\n").getBytes(StandardCharsets.US_ASCII));
      for (byte[] value : removed) {
        writeBulkString(value, outputStream);
      }
    } else if (removed.isEmpty()) {
      outputStream.write("$-1\r\n".getBytes(StandardCharsets.US_ASCII));
    } else {
      writeBulkString(removed.get(0), outputStream);
    }
  }

  private static void writeLrangeResponse(List<byte[]> arguments, OutputStream outputStream)
      throws IOException {
    long start;
    long stop;
    try {
      start = Long.parseLong(new String(arguments.get(2), StandardCharsets.US_ASCII));
      stop = Long.parseLong(new String(arguments.get(3), StandardCharsets.US_ASCII));
    } catch (NumberFormatException e) {
      writeError("value is not an integer or out of range", outputStream);
      return;
    }
    List<byte[]> list = snapshotList(new ByteArrayKey(arguments.get(1)));
    if (list == null) {
      outputStream.write("*0\r\n".getBytes(StandardCharsets.US_ASCII));
      return;
    }

    long listLength = list.size();
    if (start < 0) {
      start = Math.max(start + listLength, 0);
    }
    if (stop < 0) {
      stop = Math.max(stop + listLength, 0);
    }
    if (start >= listLength || start > stop) {
      outputStream.write("*0\r\n".getBytes(StandardCharsets.US_ASCII));
      return;
    }

    int firstIndex = (int) start;
    int lastIndex = (int) Math.min(stop, listLength - 1);
    outputStream.write(("*" + (lastIndex - firstIndex + 1) + "\r\n")
        .getBytes(StandardCharsets.US_ASCII));
    for (int i = firstIndex; i <= lastIndex; i++) {
      writeBulkString(list.get(i), outputStream);
    }
  }

  private static List<byte[]> snapshotList(ByteArrayKey key) {
    AtomicReference<List<byte[]>> snapshot = new AtomicReference<>();
    LISTS.computeIfPresent(key, (ignored, list) -> {
      snapshot.set(new ArrayList<>(list));
      return list;
    });
    return snapshot.get();
  }

  private static void writePushResponse(
      List<byte[]> arguments, OutputStream outputStream, boolean pushToHead) throws IOException {
    if (arguments.size() < 3) {
      String command = pushToHead ? "lpush" : "rpush";
      writeError("wrong number of arguments for '" + command + "' command", outputStream);
      return;
    }

    ByteArrayKey key = new ByteArrayKey(arguments.get(1));
    AtomicInteger listLength = new AtomicInteger();
    LISTS.compute(key, (ignored, list) -> {
      List<byte[]> updatedList = list == null ? new ArrayList<>() : list;
      for (int i = 2; i < arguments.size(); i++) {
        if (pushToHead) {
          updatedList.add(0, arguments.get(i));
        } else {
          updatedList.add(arguments.get(i));
        }
      }
      listLength.set(updatedList.size());
      return updatedList;
    });
    outputStream.write((":" + listLength.get() + "\r\n").getBytes(StandardCharsets.US_ASCII));
  }

  private static void writeSetResponse(List<byte[]> arguments, OutputStream outputStream)
      throws IOException {
    if (arguments.size() != 3 && arguments.size() != 5) {
      writeError("wrong number of arguments for 'set' command", outputStream);
      return;
    }

    boolean hasExpiry = arguments.size() == 5;
    long expiryNanos = 0;
    if (hasExpiry) {
      String option = new String(arguments.get(3), StandardCharsets.US_ASCII);
      if (!"PX".equalsIgnoreCase(option)) {
        writeError("syntax error", outputStream);
        return;
      }

      String expiry = new String(arguments.get(4), StandardCharsets.US_ASCII);
      long expiryMillis;
      try {
        expiryMillis = Long.parseLong(expiry);
      } catch (NumberFormatException e) {
        writeError("invalid expire time in 'set' command", outputStream);
        return;
      }
      if (expiryMillis <= 0) {
        writeError("invalid expire time in 'set' command", outputStream);
        return;
      }

      long expiryDurationNanos = TimeUnit.MILLISECONDS.toNanos(expiryMillis);
      if (expiryDurationNanos == Long.MAX_VALUE) {
        hasExpiry = false;
      } else {
        expiryNanos = System.nanoTime() + expiryDurationNanos;
      }
    }

    STORE.put(
        new ByteArrayKey(arguments.get(1)),
        new StoredValue(arguments.get(2), hasExpiry, expiryNanos));
    outputStream.write("+OK\r\n".getBytes(StandardCharsets.US_ASCII));
  }

  private static void writeBulkString(byte[] value, OutputStream outputStream) throws IOException {
    outputStream.write(("$" + value.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
    outputStream.write(value);
    outputStream.write("\r\n".getBytes(StandardCharsets.US_ASCII));
  }

  private static void writeError(String message, OutputStream outputStream) throws IOException {
    outputStream.write(("-ERR " + message + "\r\n").getBytes(StandardCharsets.UTF_8));
  }

  private static final class StoredValue {
    private final byte[] value;
    private final boolean hasExpiry;
    private final long expiryNanos;

    private StoredValue(byte[] value, boolean hasExpiry, long expiryNanos) {
      this.value = value;
      this.hasExpiry = hasExpiry;
      this.expiryNanos = expiryNanos;
    }

    private boolean isExpired(long nowNanos) {
      return hasExpiry && nowNanos - expiryNanos >= 0;
    }
  }

  private static final class ByteArrayKey {
    private final byte[] value;

    private ByteArrayKey(byte[] value) {
      this.value = value.clone();
    }

    @Override
    public boolean equals(Object other) {
      if (!(other instanceof ByteArrayKey)) {
        return false;
      }
      ByteArrayKey otherKey = (ByteArrayKey) other;
      return Arrays.equals(value, otherKey.value);
    }

    @Override
    public int hashCode() {
      return Arrays.hashCode(value);
    }
  }
}
