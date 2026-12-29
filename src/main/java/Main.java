import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class Main {
  private static final Map<ByteArrayKey, StoredValue> STORE = new ConcurrentHashMap<>();
  private static final Map<ByteArrayKey, ListState> LISTS = new ConcurrentHashMap<>();
  private static final Map<ByteArrayKey, List<StreamEntry>> STREAMS = new ConcurrentHashMap<>();
  private static final Object STREAM_MONITOR = new Object();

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
    } else if ("BLPOP".equals(command) && arguments.size() == 3) {
      writeBlpopResponse(arguments, outputStream);
    } else if ("TYPE".equals(command) && arguments.size() == 2) {
      writeTypeResponse(arguments.get(1), outputStream);
    } else if ("XADD".equals(command)) {
      writeXaddResponse(arguments, outputStream);
    } else if ("XRANGE".equals(command) && arguments.size() == 4) {
      writeXrangeResponse(arguments, outputStream);
    } else if ("XREAD".equals(command)) {
      writeXreadResponse(arguments, outputStream);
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
    } else if ("BLPOP".equals(command)) {
      writeError("wrong number of arguments for 'blpop' command", outputStream);
    } else if ("TYPE".equals(command)) {
      writeError("wrong number of arguments for 'type' command", outputStream);
    } else if ("XADD".equals(command)) {
      writeError("wrong number of arguments for 'xadd' command", outputStream);
    } else if ("XRANGE".equals(command)) {
      writeError("wrong number of arguments for 'xrange' command", outputStream);
    } else {
      writeError("unknown command '" + command.toLowerCase(Locale.ROOT) + "'", outputStream);
    }
  }

  private static void writeTypeResponse(byte[] rawKey, OutputStream outputStream)
      throws IOException {
    ByteArrayKey key = new ByteArrayKey(rawKey);
    StoredValue storedValue = STORE.get(key);
    String type = "none";
    if (storedValue != null) {
      if (storedValue.isExpired(System.nanoTime())) {
        STORE.remove(key, storedValue);
      } else {
        type = "string";
      }
    }
    if ("none".equals(type) && LISTS.containsKey(key)) {
      type = "list";
    }
    if ("none".equals(type) && STREAMS.containsKey(key)) {
      type = "stream";
    }
    outputStream.write(("+" + type + "\r\n").getBytes(StandardCharsets.US_ASCII));
  }

  private static void writeXaddResponse(List<byte[]> arguments, OutputStream outputStream)
      throws IOException {
    if (arguments.size() < 5 || arguments.size() % 2 == 0) {
      writeError("wrong number of arguments for 'xadd' command", outputStream);
      return;
    }

    ByteArrayKey key = new ByteArrayKey(arguments.get(1));
    byte[] id = arguments.get(2);
    String idText = new String(id, StandardCharsets.US_ASCII);
    boolean autoGenerateId = "*".equals(idText);
    boolean autoGenerateSequence = !autoGenerateId && idText.endsWith("-*");
    boolean autoGenerate = autoGenerateId || autoGenerateSequence;
    BigInteger millisecondsTime = null;
    StreamId parsedId = null;
    try {
      if (autoGenerateId) {
        millisecondsTime = BigInteger.valueOf(System.currentTimeMillis());
      } else if (autoGenerateSequence) {
        millisecondsTime = StreamId.parseMillisecondsTime(
            idText.substring(0, idText.length() - 2));
      } else {
        parsedId = StreamId.parse(id);
      }
    } catch (NumberFormatException e) {
      writeError("Invalid stream ID specified as stream command argument", outputStream);
      return;
    }
    if (!autoGenerate
        && parsedId.millisecondsTime.signum() == 0
        && parsedId.sequenceNumber.signum() == 0) {
      writeError("The ID specified in XADD must be greater than 0-0", outputStream);
      return;
    }
    BigInteger requestedMillisecondsTime = millisecondsTime;
    StreamId requestedId = parsedId;

    List<byte[]> fields = new ArrayList<>(arguments.subList(3, arguments.size()));
    AtomicReference<String> error = new AtomicReference<>();
    AtomicReference<StreamId> acceptedId = new AtomicReference<>();
    synchronized (STREAM_MONITOR) {
      STREAMS.compute(key, (ignored, entries) -> {
        List<StreamEntry> updatedEntries = entries == null ? new ArrayList<>() : entries;
        StreamId entryId = autoGenerate
            ? StreamId.withNextSequence(requestedMillisecondsTime, updatedEntries)
            : requestedId;
        if (!updatedEntries.isEmpty()
            && entryId.compareTo(updatedEntries.get(updatedEntries.size() - 1).id) <= 0) {
          error.set("The ID specified in XADD is equal or smaller than the target stream top item");
          return entries;
        }
        updatedEntries.add(new StreamEntry(entryId, fields));
        acceptedId.set(entryId);
        return updatedEntries;
      });
      if (error.get() == null) {
        STREAM_MONITOR.notifyAll();
      }
    }
    if (error.get() != null) {
      writeError(error.get(), outputStream);
      return;
    }
    byte[] responseId = autoGenerate
        ? acceptedId.get().toString().getBytes(StandardCharsets.US_ASCII)
        : id;
    writeBulkString(responseId, outputStream);
  }

  private static void writeXrangeResponse(List<byte[]> arguments, OutputStream outputStream)
      throws IOException {
    StreamId start;
    boolean unboundedEnd = "+".equals(new String(arguments.get(3), StandardCharsets.US_ASCII));
    StreamId end;
    try {
      start = StreamId.parseRangeBoundary(arguments.get(2), false);
      end = unboundedEnd ? null : StreamId.parseRangeBoundary(arguments.get(3), true);
    } catch (NumberFormatException e) {
      writeError("Invalid stream ID specified as stream command argument", outputStream);
      return;
    }

    List<StreamEntry> entries = snapshotStream(new ByteArrayKey(arguments.get(1)));
    List<StreamEntry> matchingEntries = new ArrayList<>();
    if (entries != null) {
      for (StreamEntry entry : entries) {
        if (entry.id.compareTo(start) >= 0
            && (unboundedEnd || entry.id.compareTo(end) <= 0)) {
          matchingEntries.add(entry);
        }
      }
    }

    outputStream.write(("*" + matchingEntries.size() + "\r\n")
        .getBytes(StandardCharsets.US_ASCII));
    for (StreamEntry entry : matchingEntries) {
      outputStream.write("*2\r\n".getBytes(StandardCharsets.US_ASCII));
      writeBulkString(entry.id.toString().getBytes(StandardCharsets.US_ASCII), outputStream);
      outputStream.write(("*" + entry.fields.size() + "\r\n")
          .getBytes(StandardCharsets.US_ASCII));
      for (byte[] field : entry.fields) {
        writeBulkString(field, outputStream);
      }
    }
  }

  private static void writeXreadResponse(List<byte[]> arguments, OutputStream outputStream)
      throws IOException {
    boolean blocking = false;
    long timeoutMillis = 0;
    int streamsKeywordIndex = 1;
    if (arguments.size() > 1
        && "BLOCK".equalsIgnoreCase(
            new String(arguments.get(1), StandardCharsets.US_ASCII))) {
      if (arguments.size() < 6) {
        writeError("wrong number of arguments for 'xread' command", outputStream);
        return;
      }
      blocking = true;
      try {
        timeoutMillis = Long.parseLong(
            new String(arguments.get(2), StandardCharsets.US_ASCII));
      } catch (NumberFormatException e) {
        writeError("timeout is not an integer or out of range", outputStream);
        return;
      }
      if (timeoutMillis < 0) {
        writeError("timeout is negative", outputStream);
        return;
      }
      streamsKeywordIndex = 3;
    }
    if (arguments.size() <= streamsKeywordIndex
        || !"STREAMS".equalsIgnoreCase(
            new String(arguments.get(streamsKeywordIndex), StandardCharsets.US_ASCII))) {
      writeError("syntax error", outputStream);
      return;
    }

    int dataStart = streamsKeywordIndex + 1;
    int streamDataCount = arguments.size() - dataStart;
    if (streamDataCount < 2 || streamDataCount % 2 != 0) {
      writeError("syntax error", outputStream);
      return;
    }
    int streamCount = streamDataCount / 2;
    List<byte[]> keys = new ArrayList<>(streamCount);
    List<StreamId> startIds = new ArrayList<>(streamCount);
    List<Boolean> startsAtLatest = new ArrayList<>(streamCount);
    for (int i = 0; i < streamCount; i++) {
      keys.add(arguments.get(dataStart + i));
      byte[] rawId = arguments.get(dataStart + streamCount + i);
      if ("$".equals(new String(rawId, StandardCharsets.US_ASCII))) {
        startIds.add(new StreamId(BigInteger.ZERO, BigInteger.ZERO));
        startsAtLatest.add(true);
      } else {
        try {
          startIds.add(StreamId.parse(rawId));
          startsAtLatest.add(false);
        } catch (NumberFormatException e) {
          writeError("Invalid stream ID specified as stream command argument", outputStream);
          return;
        }
      }
    }

    long timeoutNanos = timeoutMillis == 0
        ? 0
        : timeoutMillis > Long.MAX_VALUE / 1_000_000L
            ? Long.MAX_VALUE
            : TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
    long startedAt = System.nanoTime();
    List<byte[]> matchingKeys = new ArrayList<>();
    List<List<StreamEntry>> matchingStreams = new ArrayList<>();
    synchronized (STREAM_MONITOR) {
      for (int i = 0; i < streamCount; i++) {
        if (startsAtLatest.get(i)) {
          List<StreamEntry> entries = snapshotStream(new ByteArrayKey(keys.get(i)));
          StreamId latestId = entries == null || entries.isEmpty()
              ? new StreamId(BigInteger.ZERO, BigInteger.ZERO)
              : entries.get(entries.size() - 1).id;
          startIds.set(i, latestId);
        }
      }
      while (true) {
        matchingKeys.clear();
        matchingStreams.clear();
        for (int i = 0; i < streamCount; i++) {
          List<StreamEntry> entries = snapshotStream(new ByteArrayKey(keys.get(i)));
          List<StreamEntry> matchingEntries = new ArrayList<>();
          if (entries != null) {
            for (StreamEntry entry : entries) {
              if (entry.id.compareTo(startIds.get(i)) > 0) {
                matchingEntries.add(entry);
              }
            }
          }
          if (!matchingEntries.isEmpty()) {
            matchingKeys.add(keys.get(i));
            matchingStreams.add(matchingEntries);
          }
        }
        if (!matchingStreams.isEmpty() || !blocking) {
          break;
        }
        try {
          if (timeoutNanos == 0) {
            STREAM_MONITOR.wait();
          } else {
            long remainingNanos = timeoutNanos - (System.nanoTime() - startedAt);
            if (remainingNanos <= 0) {
              break;
            }
            long remainingMillis = TimeUnit.NANOSECONDS.toMillis(remainingNanos);
            int remainingNanosPart = (int) (remainingNanos
                - TimeUnit.MILLISECONDS.toNanos(remainingMillis));
            STREAM_MONITOR.wait(remainingMillis, remainingNanosPart);
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IOException("XREAD interrupted while waiting for stream entries", e);
        }
      }
    }

    if (matchingStreams.isEmpty()) {
      outputStream.write("*-1\r\n".getBytes(StandardCharsets.US_ASCII));
      return;
    }

    outputStream.write(("*" + matchingStreams.size() + "\r\n")
        .getBytes(StandardCharsets.US_ASCII));
    for (int i = 0; i < matchingStreams.size(); i++) {
      outputStream.write("*2\r\n".getBytes(StandardCharsets.US_ASCII));
      writeBulkString(matchingKeys.get(i), outputStream);
      List<StreamEntry> matchingEntries = matchingStreams.get(i);
      outputStream.write(("*" + matchingEntries.size() + "\r\n")
          .getBytes(StandardCharsets.US_ASCII));
      for (StreamEntry entry : matchingEntries) {
        outputStream.write("*2\r\n".getBytes(StandardCharsets.US_ASCII));
        writeBulkString(entry.id.toString().getBytes(StandardCharsets.US_ASCII), outputStream);
        outputStream.write(("*" + entry.fields.size() + "\r\n")
            .getBytes(StandardCharsets.US_ASCII));
        for (byte[] field : entry.fields) {
          writeBulkString(field, outputStream);
        }
      }
    }
  }

  private static List<StreamEntry> snapshotStream(ByteArrayKey key) {
    AtomicReference<List<StreamEntry>> snapshot = new AtomicReference<>();
    STREAMS.computeIfPresent(key, (ignored, entries) -> {
      snapshot.set(new ArrayList<>(entries));
      return entries;
    });
    return snapshot.get();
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

    List<byte[]> removed = new ArrayList<>();
    ListState state = LISTS.get(new ByteArrayKey(arguments.get(1)));
    if (state != null) {
      synchronized (state) {
        int count = (int) Math.min(countToPop, state.values.size());
        removed.addAll(state.values.subList(0, count));
        state.values.subList(0, count).clear();
      }
    }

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

  private static void writeBlpopResponse(List<byte[]> arguments, OutputStream outputStream)
      throws IOException {
    BigDecimal timeoutSeconds;
    try {
      timeoutSeconds = new BigDecimal(new String(arguments.get(2), StandardCharsets.US_ASCII));
    } catch (NumberFormatException e) {
      writeError("timeout is not a float or out of range", outputStream);
      return;
    }
    if (timeoutSeconds.signum() < 0) {
      writeError("timeout must be non-negative", outputStream);
      return;
    }

    long timeoutNanos = 0;
    if (timeoutSeconds.signum() > 0) {
      BigDecimal timeoutNanosValue = timeoutSeconds
          .movePointRight(9)
          .setScale(0, RoundingMode.CEILING);
      timeoutNanos = timeoutNanosValue.compareTo(BigDecimal.valueOf(Long.MAX_VALUE)) > 0
          ? Long.MAX_VALUE
          : timeoutNanosValue.longValue();
    }

    byte[] value = waitForListValue(new ByteArrayKey(arguments.get(1)), timeoutNanos);
    if (value == null) {
      outputStream.write("*-1\r\n".getBytes(StandardCharsets.US_ASCII));
      return;
    }
    outputStream.write("*2\r\n".getBytes(StandardCharsets.US_ASCII));
    writeBulkString(arguments.get(1), outputStream);
    writeBulkString(value, outputStream);
  }

  private static byte[] waitForListValue(ByteArrayKey key, long timeoutNanos) throws IOException {
    long startedAt = System.nanoTime();
    ListState state = LISTS.computeIfAbsent(key, ignored -> new ListState());
    synchronized (state) {
      dispatchWaitingClients(state);
      if (state.waiters.isEmpty() && !state.values.isEmpty()) {
        return state.values.remove(0);
      }

      BlockingWaiter waiter = new BlockingWaiter();
      state.waiters.addLast(waiter);
      while (!waiter.completed) {
        try {
          if (timeoutNanos == 0) {
            state.wait();
          } else {
            long remainingNanos = timeoutNanos - (System.nanoTime() - startedAt);
            if (remainingNanos <= 0) {
              state.waiters.remove(waiter);
              return null;
            }
            long remainingMillis = TimeUnit.NANOSECONDS.toMillis(remainingNanos);
            int remainingNanosPart = (int) (remainingNanos
                - TimeUnit.MILLISECONDS.toNanos(remainingMillis));
            state.wait(remainingMillis, remainingNanosPart);
          }
        } catch (InterruptedException e) {
          if (waiter.completed) {
            Thread.currentThread().interrupt();
            return waiter.value;
          }
          state.waiters.remove(waiter);
          Thread.currentThread().interrupt();
          throw new IOException("BLPOP interrupted while waiting for an element", e);
        }
      }
      return waiter.value;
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
    ListState state = LISTS.get(key);
    if (state == null) {
      return null;
    }
    synchronized (state) {
      return new ArrayList<>(state.values);
    }
  }

  private static void writePushResponse(
      List<byte[]> arguments, OutputStream outputStream, boolean pushToHead) throws IOException {
    if (arguments.size() < 3) {
      String command = pushToHead ? "lpush" : "rpush";
      writeError("wrong number of arguments for '" + command + "' command", outputStream);
      return;
    }

    ByteArrayKey key = new ByteArrayKey(arguments.get(1));
    ListState state = LISTS.computeIfAbsent(key, ignored -> new ListState());
    int listLength;
    synchronized (state) {
      for (int i = 2; i < arguments.size(); i++) {
        if (pushToHead) {
          state.values.add(0, arguments.get(i));
        } else {
          state.values.add(arguments.get(i));
        }
      }
      listLength = state.values.size();
      dispatchWaitingClients(state);
      state.notifyAll();
    }
    outputStream.write((":" + listLength + "\r\n").getBytes(StandardCharsets.US_ASCII));
  }

  private static void dispatchWaitingClients(ListState state) {
    while (!state.waiters.isEmpty() && !state.values.isEmpty()) {
      BlockingWaiter waiter = state.waiters.removeFirst();
      waiter.value = state.values.remove(0);
      waiter.completed = true;
    }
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

  private static final class ListState {
    private final List<byte[]> values = new ArrayList<>();
    private final Deque<BlockingWaiter> waiters = new ArrayDeque<>();
  }

  private static final class BlockingWaiter {
    private byte[] value;
    private boolean completed;
  }

  private static final class StreamEntry {
    private final StreamId id;
    private final List<byte[]> fields;

    private StreamEntry(StreamId id, List<byte[]> fields) {
      this.id = id;
      this.fields = new ArrayList<>(fields);
    }
  }

  private static final class StreamId implements Comparable<StreamId> {
    private final BigInteger millisecondsTime;
    private final BigInteger sequenceNumber;

    private StreamId(BigInteger millisecondsTime, BigInteger sequenceNumber) {
      this.millisecondsTime = millisecondsTime;
      this.sequenceNumber = sequenceNumber;
    }

    private static StreamId withNextSequence(
        BigInteger millisecondsTime, List<StreamEntry> entries) {
      BigInteger sequenceNumber = millisecondsTime.signum() == 0
          ? BigInteger.ONE
          : BigInteger.ZERO;
      if (!entries.isEmpty()) {
        StreamId lastId = entries.get(entries.size() - 1).id;
        if (millisecondsTime.equals(lastId.millisecondsTime)) {
          sequenceNumber = lastId.sequenceNumber.add(BigInteger.ONE);
        }
      }
      return new StreamId(millisecondsTime, sequenceNumber);
    }

    private static StreamId parse(byte[] id) {
      String text = new String(id, StandardCharsets.US_ASCII);
      int separator = text.indexOf('-');
      if (separator <= 0 || separator != text.lastIndexOf('-') || separator == text.length() - 1) {
        throw new NumberFormatException("Invalid stream ID");
      }
      String millisecondsTime = text.substring(0, separator);
      String sequenceNumber = text.substring(separator + 1);
      if (!containsOnlyDigits(sequenceNumber)) {
        throw new NumberFormatException("Invalid stream ID");
      }
      return new StreamId(parseMillisecondsTime(millisecondsTime), new BigInteger(sequenceNumber));
    }

    private static StreamId parseRangeBoundary(byte[] id, boolean isEnd) {
      String text = new String(id, StandardCharsets.US_ASCII);
      if (!isEnd && "-".equals(text)) {
        return new StreamId(BigInteger.ZERO, BigInteger.ZERO);
      }
      if (text.indexOf('-') == -1) {
        BigInteger sequenceNumber = isEnd
            ? BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE)
            : BigInteger.ZERO;
        return new StreamId(parseMillisecondsTime(text), sequenceNumber);
      }
      return parse(id);
    }

    private static BigInteger parseMillisecondsTime(String value) {
      if (!containsOnlyDigits(value)) {
        throw new NumberFormatException("Invalid stream ID");
      }
      return new BigInteger(value);
    }

    private static boolean containsOnlyDigits(String value) {
      for (int i = 0; i < value.length(); i++) {
        if (value.charAt(i) < '0' || value.charAt(i) > '9') {
          return false;
        }
      }
      return true;
    }

    @Override
    public int compareTo(StreamId other) {
      int timeComparison = millisecondsTime.compareTo(other.millisecondsTime);
      return timeComparison != 0 ? timeComparison : sequenceNumber.compareTo(other.sequenceNumber);
    }

    @Override
    public String toString() {
      return millisecondsTime + "-" + sequenceNumber;
    }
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
