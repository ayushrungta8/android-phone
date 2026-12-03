package app.stremioorigin.phone;

import android.util.Log;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** A private HTTP range reader for VLC, with a bounded disk window ahead of its reads. */
final class PlaybackCache {
    private static final int CHUNK = 2 << 20;
    private static final int AHEAD = 64;
    private static final int NEXT = 4;
    private static final long RESERVE = 2L << 30;
    private static final long WARM_TTL = 6 * 60_000;
    private static final Pattern CONTENT_RANGE = Pattern.compile("bytes (\\d+)-(\\d+)/(\\d+)");
    private static final Pattern REQUEST_RANGE = Pattern.compile("bytes=(\\d+)-(\\d*)");
    private static final ExecutorService readers = new ThreadPoolExecutor(
            4, 4, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(8));
    private static final ScheduledExecutorService workers = Executors.newScheduledThreadPool(2);
    private static final ExecutorService resumeWorkers = Executors.newFixedThreadPool(3);
    private static final ExecutorService startupWorkers = Executors.newFixedThreadPool(2);
    private static final int STARTUP_PROBE = 64 << 10;
    private static final int STARTUP_VIDEO = 16 << 20;
    private static final int RESUME_PROBE_AHEAD = 512 << 10;
    private static final int STARTUP_INDEX = 3 << 20;
    private static final int RESUME_VIDEO = 8 << 20;
    private static ServerSocket server;
    private static File directory;
    private static volatile Entry active, warm, resume;
    static volatile boolean coldStartupEnabled = true;

    private PlaybackCache() {}

    private static native long videoCluster(byte[] head, byte[] cues, int cuesLength, long startMs);

    private static boolean eligible(String source) {
        try {
            URL url = new URL(source);
            String path = url.getPath().toLowerCase(Locale.ROOT);
            return ("https".equals(url.getProtocol()) || "http".equals(url.getProtocol()))
                    && !path.endsWith(".m3u8") && !path.endsWith(".mpd");
        } catch (MalformedURLException e) {
            return false;
        }
    }

    private static synchronized boolean start() {
        if (server != null) return true;
        try {
            directory = new File(MainActivity.appCtx.getCacheDir(), "playback");
            directory.mkdirs();
            File[] files = directory.listFiles();
            if (files == null) return false;
            for (File file : files) if (file.getName().endsWith(".part")) file.delete();
            server = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"));
            new Thread(() -> {
                while (!server.isClosed()) {
                    try {
                        Socket socket = server.accept();
                        try {
                            readers.execute(() -> serve(socket));
                        } catch (RejectedExecutionException e) {
                            socket.close();
                        }
                    } catch (IOException e) {
                        break;
                    }
                }
            }, "playback-cache-http").start();
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    static synchronized void warm(String source) {
        if (!eligible(source) || !start() || !room()) return;
        if (warm != null && warm.source.equals(source) && !warm.failed) { warm.requestFill(); return; }
        if (warm != null) warm.close();
        Entry next = new Entry(source);
        warm = next;
        next.requestFill();
        workers.schedule(() -> expire(next), WARM_TTL, TimeUnit.MILLISECONDS);
    }

    static synchronized boolean ready(String source) {
        if (warm == null || !warm.source.equals(source) || warm.failed || !room()) return false;
        long bytes = warm.diskBytes();
        return bytes > 0 && bytes >= Math.min((long) NEXT * CHUNK, warm.size);
    }

    static synchronized void warmResume(String source, long index, long indexLength, long cluster, long fileSize) {
        if (!eligible(source) || index < 0 || indexLength <= 0 || indexLength > 8L * CHUNK ||
                cluster < 0 || cluster >= fileSize || index > fileSize - indexLength || !start() || !room()) return;
        if (resume != null) resume.close();
        Entry entry = new Entry(source, fileSize);
        resume = entry;
        long indexChunk = index / CHUNK;
        int indexChunks = (int) ((index % CHUNK + indexLength + CHUNK - 1) / CHUNK);
        long resumeFirst = Math.max(0, cluster / CHUNK - 8);
        CompletableFuture.allOf(
                entry.prefetch(0, 24),
                entry.prefetch(indexChunk, indexChunks),
                entry.prefetch(resumeFirst, 40)
        ).whenComplete((unused, error) -> {
            if (entry.closed) return;
            if (error == null && !entry.failed) {
                entry.resumeReady = true;
                Log.i("OriginCache", "resume ranges ready");
            } else {
                expireResume(entry);
                Log.i("OriginCache", "resume ranges unavailable");
            }
        });
        workers.schedule(() -> expireResume(entry), WARM_TTL, TimeUnit.MILLISECONDS);
    }

    private static synchronized void expireResume(Entry entry) {
        if (resume == entry) {
            resume = null;
            entry.close();
        }
    }

    static synchronized boolean resumeReady(String source) {
        return resume != null && resume.resumeReady && !resume.failed && resume.source.equals(source);
    }

    static boolean usingWarmResume() {
        Entry entry = active;
        return entry != null && entry.resumeReady;
    }

    static synchronized void cancelResume() {
        if (resume != null) expireResume(resume);
    }

    private static synchronized void expire(Entry entry) {
        if (warm == entry) {
            warm = null;
            entry.close();
        }
    }

    static synchronized String open(String source, long startMs) {
        stop();
        if (resumeReady(source)) {
            active = resume;
            resume = null;
            Log.i("OriginCache", "using warm resume ranges");
            return "http://127.0.0.1:" + server.getLocalPort() + "/" + active.key;
        }
        cancelResume();
        // An incomplete prefetch never holds up a tap.
        if (!ready(source)) {
            discardWarm();
            if (coldStartupEnabled && coldCandidate(source) && start()) {
                Entry entry = new Entry(source);
                entry.startCold(startMs);
                active = entry;
                return "http://127.0.0.1:" + server.getLocalPort() + "/" + entry.key;
            }
            return source;
        }
        active = warm;
        warm = null;
        Log.i("OriginCache", "next episode promoted with " + active.diskBytes() + " stored bytes");
        return "http://127.0.0.1:" + server.getLocalPort() + "/" + active.key;
    }

    private static boolean coldCandidate(String source) {
        try {
            URL url = new URL(source);
            return url.getProtocol().equals("https") && url.getPath().toLowerCase(Locale.ROOT).endsWith(".mkv");
        } catch (MalformedURLException e) {
            return false;
        }
    }

    static synchronized void stop() {
        if (active != null) active.close();
        active = null;
    }

    static synchronized void discardWarm() {
        if (warm != null) expire(warm);
    }

    private static boolean room() {
        return directory.getUsableSpace() > RESERVE + CHUNK;
    }

    private static final class OpeningRange implements Closeable {
        final HttpURLConnection connection;
        final InputStream input;
        final byte[] prefix;
        final long last;

        OpeningRange(HttpURLConnection connection, InputStream input, byte[] prefix, long last) {
            this.connection = connection;
            this.input = input;
            this.prefix = prefix;
            this.last = last;
        }

        @Override public void close() {
            connection.disconnect();
            try { input.close(); } catch (IOException ignored) {}
        }
    }

    private static final class Entry {
        final String source;
        final long expectedSize;
        final String key = UUID.randomUUID().toString();
        final Map<Long, File> chunks = new LinkedHashMap<>(16, .75f, true);
        final Map<Long, FutureTask<byte[]>> requests = new HashMap<>();
        volatile boolean closed, failed, resumeReady;
        volatile long size, cursor;
        volatile URL resolved;
        String type = "application/octet-stream", etag, modified;
        boolean filling, loggedRead, loggedAhead;
        int loggedMisses;
        CompletableFuture<MkvStartup> coldStartup;
        StartupVideo coldVideo, coldIndex;
        volatile StartupVideo coldTarget;
        OpeningRange coldOpening;
        boolean coldPassThrough;

        Entry(String source) { this(source, 0); }

        Entry(String source, long expectedSize) {
            this.source = source;
            this.expectedSize = expectedSize;
        }

        void startCold(long startMs) {
            coldStartup = CompletableFuture.supplyAsync(() -> {
                try {
                    OpeningRange opening = probeCold();
                    MkvStartup layout = MkvStartup.inspect(opening.prefix, size);
                    if (layout != null) {
                        opening.close();
                        long start = layout.afterAttachments;
                        StartupVideo index = startMs > 0 && layout.cues >= 0
                                ? new StartupVideo(layout.cues, (int) Math.min(size - layout.cues, STARTUP_INDEX))
                                : null;
                        StartupVideo video = new StartupVideo(start, (int) Math.min(size - start, STARTUP_VIDEO),
                                index == null ? 0 : RESUME_PROBE_AHEAD);
                        synchronized (this) {
                            if (closed) return null;
                            coldVideo = video;
                            coldIndex = index;
                        }
                        if (index != null)
                            startupWorkers.execute(() -> startupIndex(layout, opening.prefix, index, startMs));
                        startupWorkers.execute(() -> startupRange(video, true, null));
                        Log.i("OriginCache", "using inspected cold MKV startup");
                    } else {
                        synchronized (this) {
                            if (closed) opening.close();
                            else {
                                coldOpening = opening;
                                coldPassThrough = true;
                            }
                        }
                    }
                    return layout;
                } catch (IOException | IllegalArgumentException e) {
                    return null;
                }
            }, startupWorkers);
        }

        private OpeningRange probeCold() throws IOException {
            HttpURLConnection connection = upstream(new URL(source), 0, -1);
            try {
                if (closed || connection.getResponseCode() != 206) throw new IOException("range unavailable");
                String contentRange = connection.getHeaderField("Content-Range");
                Matcher match = CONTENT_RANGE.matcher(contentRange == null ? "" : contentRange);
                if (!match.matches()) throw new IOException("range missing");
                size = Long.parseLong(match.group(3));
                if (size <= 0) throw new IOException("empty startup file");
                etag = connection.getHeaderField("ETag");
                modified = connection.getHeaderField("Last-Modified");
                String mime = connection.getContentType();
                if (mime != null && !mime.contains("\r") && !mime.contains("\n")) type = mime;
                long last = streamEnd(connection, 0, size - 1);
                byte[] prefix = new byte[(int) Math.min(last + 1, STARTUP_PROBE)];
                DataInputStream input = new DataInputStream(connection.getInputStream());
                input.readFully(prefix);
                return new OpeningRange(connection, input, prefix, last);
            } catch (IOException | IllegalArgumentException e) {
                connection.disconnect();
                throw e;
            }
        }

        private void startupIndex(MkvStartup layout, byte[] head, StartupVideo index, long startMs) {
            startupRange(index, false, (count) -> {
                int size = MkvStartup.cuesLength(index.bytes);
                if (size > 0 && count >= size && coldTarget == null)
                    startResumeVideo(layout, head, index, startMs, size);
            });
        }

        private void startResumeVideo(MkvStartup layout, byte[] head, StartupVideo index, long startMs, int length) {
            long target = videoCluster(head, index.bytes, length, startMs);
            if (target < layout.afterAttachments || target >= index.start) return;
            synchronized (this) {
                if (closed) return;
                StartupVideo span = new StartupVideo(target, (int) Math.min(size - target, RESUME_VIDEO));
                coldTarget = span;
                resumeWorkers.execute(() -> startupRange(span, true, null));
            }
            Log.i("OriginCache", "prefetching resume range at byte " + target);
        }

        private void startupRange(StartupVideo video, boolean keepTail, java.util.function.IntConsumer onRead) {
            HttpURLConnection connection = null;
            long started = System.nanoTime();
            try {
                if (closed) return;
                long last = keepTail ? size - 1 : video.start + video.bytes.length - 1;
                connection = upstream(resolved != null ? resolved : new URL(source), video.start,
                        keepTail ? -1 : last);
                long end = streamEnd(connection, video.start, last);
                int length = (int) Math.min(end - video.start + 1, video.bytes.length);
                InputStream in = connection.getInputStream();
                int offset = 0;
                while (offset < length && !closed) {
                    int allowed = video.readAllowance(offset, length);
                    if (allowed == 0) break;
                    int count = in.read(video.bytes, offset, allowed);
                    if (count < 0) break;
                    if (offset == 0 && coldIndex != null && VideoPlane.reportStartupFrames)
                        Log.i("OriginCache", "first upstream byte at " + video.start + " after "
                                + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) + " ms");
                    offset += count;
                    if (onRead != null) onRead.accept(offset);
                    video.publish(offset);
                }
                if (keepTail && offset == video.bytes.length && video.start + offset <= end &&
                        video.keepTail(new OpeningRange(connection, in, video.bytes, end)))
                    connection = null;
            } catch (IOException | IllegalArgumentException ignored) {
                // Serve any received bytes, then use the normal upstream range reader.
            } finally {
                video.finish();
                if (connection != null) connection.disconnect();
            }
        }

        synchronized void close() {
            closed = true;
            if (coldVideo != null) coldVideo.close();
            if (coldIndex != null) coldIndex.close();
            if (coldTarget != null) coldTarget.close();
            if (coldOpening != null) {
                coldOpening.close();
                coldOpening = null;
            }
            for (File file : chunks.values()) file.delete();
            chunks.clear();
        }

        synchronized long diskBytes() {
            long bytes = 0;
            for (File file : chunks.values()) bytes += file.length();
            return bytes;
        }

        synchronized byte[] readStored(long index) {
            File file = chunks.get(index);
            if (file == null) return null;
            try (DataInputStream stream = new DataInputStream(new FileInputStream(file))) {
                byte[] data = new byte[(int) file.length()];
                stream.readFully(data);
                if (!loggedRead && this == active) {
                    loggedRead = true;
                    Log.i("OriginCache", "VLC served from disk at byte " + index * CHUNK);
                }
                return data;
            } catch (IOException e) {
                chunks.remove(index);
                file.delete();
                return null;
            }
        }

        byte[] chunk(long index) throws IOException {
            FutureTask<byte[]> task;
            boolean fetch;
            synchronized (this) {
                if (closed || failed) throw new IOException("cache closed");
                byte[] cached = readStored(index);
                if (cached != null) return cached;
                task = requests.get(index);
                fetch = task == null;
                if (fetch) {
                    task = new FutureTask<>(() -> download(index));
                    requests.put(index, task);
                }
            }
            if (fetch) task.run();
            try {
                return task.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            } catch (ExecutionException e) {
                throw new IOException(e.getCause());
            } finally {
                if (fetch) synchronized (this) { requests.remove(index); }
            }
        }

        private HttpURLConnection upstream(URL endpoint, long first, long last) throws IOException {
            HttpURLConnection upstream = (HttpURLConnection) endpoint.openConnection(Proxy.NO_PROXY);
            upstream.setConnectTimeout(6000);
            upstream.setReadTimeout(8000);
            upstream.setRequestProperty("Range", "bytes=" + first + "-" + (last < 0 ? "" : Long.toString(last)));
            upstream.setRequestProperty("Accept-Encoding", "identity");
            upstream.setRequestProperty("User-Agent", "StremioOrigin/0.1 (Android; phone)");
            synchronized (this) {
                if (etag != null && !etag.startsWith("W/")) upstream.setRequestProperty("If-Range", etag);
                else if (modified != null) upstream.setRequestProperty("If-Range", modified);
            }
            return upstream;
        }

        long streamMiss(OutputStream out, long first, long end) throws IOException {
            synchronized (this) {
                for (long index : chunks.keySet()) {
                    long offset = index * CHUNK;
                    if (offset > first) end = Math.min(end, offset - 1);
                }
                if (loggedMisses++ < 12) Log.i("OriginCache", "streaming uncached range at byte " + first);
            }
            URL direct = resolved;
            HttpURLConnection upstream = direct != null ? upstream(direct, first, end) : null;
            long last = -1;
            if (upstream != null) {
                try { last = streamEnd(upstream, first, end); }
                catch (IOException e) { upstream.disconnect(); upstream = null; }
            }
            if (upstream == null) {
                upstream = upstream(new URL(source), first, end);
                try { last = streamEnd(upstream, first, end); }
                catch (IOException e) { upstream.disconnect(); throw e; }
            }
            try (InputStream in = upstream.getInputStream()) {
                return pipe(out, in, first, last);
            } finally {
                upstream.disconnect();
            }
        }

        long pipe(OutputStream out, InputStream in, long at, long last) throws IOException {
            byte[] buffer = new byte[65536];
            while (at <= last && !closed && !failed) {
                int read = in.read(buffer, 0, (int) Math.min(last - at + 1, buffer.length));
                if (read < 0) throw new EOFException();
                out.write(buffer, 0, read);
                at += read;
            }
            return at;
        }

        synchronized OpeningRange takeOpening() {
            OpeningRange opening = coldOpening;
            coldOpening = null;
            return opening;
        }

        private long streamEnd(HttpURLConnection upstream, long first, long end) throws IOException {
            if (closed || failed || upstream.getResponseCode() != 206) throw new IOException("range unavailable");
            String range = upstream.getHeaderField("Content-Range");
            Matcher match = CONTENT_RANGE.matcher(range == null ? "" : range);
            String encoding = upstream.getContentEncoding();
            if (!match.matches() || Long.parseLong(match.group(1)) != first ||
                    Long.parseLong(match.group(3)) != size ||
                    (encoding != null && !encoding.equalsIgnoreCase("identity")))
                throw new IOException("unexpected range");
            long last = Long.parseLong(match.group(2));
            if (last < first || last > end) throw new IOException("unexpected range end");
            String tag = upstream.getHeaderField("ETag");
            String date = upstream.getHeaderField("Last-Modified");
            synchronized (this) {
                boolean changed = etag != null && tag != null ? !etag.equals(tag) :
                        modified != null && date != null && !modified.equals(date);
                if (changed) {
                    failed = true;
                    throw new IOException("source changed");
                }
            }
            resolved = upstream.getURL();
            return last;
        }

        private byte[] download(long index) throws IOException {
            return download(index, 1);
        }

        CompletableFuture<Void> prefetch(long index, int count) {
            return CompletableFuture.runAsync(() -> {
                if (closed || failed) throw new CompletionException(new IOException("cache closed"));
                try {
                    byte[] data = download(index, count);
                    synchronized (this) {
                        for (int off = 0; off < data.length; off += CHUNK)
                            if (!chunks.containsKey(index + off / CHUNK)) throw new IOException("range not stored");
                    }
                } catch (IOException e) {
                    throw new CompletionException(e);
                }
            }, resumeWorkers);
        }

        private byte[] download(long index, int count) throws IOException {
            URL original = new URL(source);
            URL endpoint = resolved;
            if (endpoint != null) {
                try {
                    return fetch(endpoint, index, count);
                } catch (IOException e) {
                    if (closed || failed || endpoint.toExternalForm().equals(source)) throw e;
                    if (resolved == endpoint) resolved = null;
                }
            }
            return fetch(original, index, count);
        }

        private byte[] fetch(URL endpoint, long index, int count) throws IOException {
            long first = index * CHUNK;
            long stop = first + (long) count * CHUNK;
            if (expectedSize > 0) stop = Math.min(stop, expectedSize);
            if (stop <= first) throw new IOException("range starts after EOF");
            HttpURLConnection upstream = upstream(endpoint, first, stop - 1);
            try {
                int status = upstream.getResponseCode();
                if (status != 206) throw new IOException("range response " + status);
                String range = upstream.getHeaderField("Content-Range");
                Matcher match = CONTENT_RANGE.matcher(range == null ? "" : range);
                if (!match.matches() || Long.parseLong(match.group(1)) != first)
                    throw new IOException("unexpected range");
                long total = Long.parseLong(match.group(3));
                long end = Long.parseLong(match.group(2));
                String mime = upstream.getContentType();
                if (mime != null) mime = mime.toLowerCase(Locale.ROOT);
                String encoding = upstream.getContentEncoding();
                if (encoding != null && !encoding.equalsIgnoreCase("identity"))
                    throw new IOException("encoded range");
                String tag = upstream.getHeaderField("ETag");
                String date = upstream.getHeaderField("Last-Modified");
                if (total <= first || end != Math.min(stop, total) - 1 ||
                        (expectedSize > 0 && expectedSize != total) ||
                        (mime != null && (mime.contains("mpegurl") || mime.contains("dash+xml") ||
                                          mime.startsWith("text/") || mime.contains("json"))))
                    throw new IOException("source is not a ranged media file");
                byte[] data = new byte[(int) (end - first + 1)];
                try (InputStream in = upstream.getInputStream()) {
                    for (int offset = 0; offset < data.length;) {
                        if (closed || failed) throw new IOException("cache closed");
                        int read = in.read(data, offset, Math.min(65536, data.length - offset));
                        if (read < 0) throw new EOFException();
                        offset += read;
                    }
                }
                if (first == 0 && data.length >= 7) {
                    String marker = new String(data, 0, Math.min(10, data.length), StandardCharsets.UTF_8);
                    if (marker.startsWith("#EXTM3U") || marker.startsWith("\uFEFF#EXTM3U"))
                        throw new IOException("playlist");
                }
                synchronized (this) {
                    if (closed) throw new IOException("cache closed");
                    boolean changed = etag != null && tag != null ? !etag.equals(tag) :
                            modified != null && date != null && !modified.equals(date);
                    if (size > 0 && (size != total || changed)) {
                        failed = true;
                        throw new IOException("source changed");
                    }
                    size = total;
                    if (tag != null) etag = tag;
                    if (date != null) modified = date;
                    resolved = upstream.getURL();
                    if (mime != null) type = mime;
                    if (room()) {
                        for (int off = 0; off < data.length; off += CHUNK)
                            store(index + off / CHUNK, data, off, Math.min(CHUNK, data.length - off));
                    }
                }
                return data;
            } finally {
                upstream.disconnect();
            }
        }

        private void store(long index, byte[] data, int offset, int length) {
            if (chunks.containsKey(index)) return;
            int limit = this == warm ? NEXT : AHEAD + 8;
            while (chunks.size() >= limit) {
                Iterator<File> it = chunks.values().iterator();
                it.next().delete();
                it.remove();
            }
            File file = new File(directory, key + "-" + index + ".part");
            try (FileOutputStream out = new FileOutputStream(file)) {
                out.write(data, offset, length);
            } catch (IOException e) {
                file.delete();
                return;
            }
            chunks.put(index, file);
        }

        synchronized void requestFill() {
            if (filling || failed || closed || !room()) return;
            filling = true;
            workers.execute(this::fill);
        }

        void fill() {
            try {
                long index = this == warm ? 0 : cursor;
                while (!closed && !failed && room() && (size == 0 || index * CHUNK < size)) {
                    boolean next = this == warm;
                    if (next && index >= NEXT) break;
                    if (!next && index >= cursor + AHEAD) break;
                    if (!next && index < cursor) index = cursor;
                    boolean stored;
                    synchronized (this) { stored = chunks.containsKey(index); }
                    if (!stored) chunk(index);
                    index++;
                }
                long bytes = diskBytes();
                if (this == warm && bytes > 0)
                    Log.i("OriginCache", "next episode stored " + bytes + " bytes");
                if (this == active && !loggedAhead && bytes > 8 * CHUNK) {
                    loggedAhead = true;
                    Log.i("OriginCache", "current episode read-ahead stored " + bytes + " bytes");
                }
            } catch (IOException e) {
                // Avoid exception text, which can include source URLs.
                if (!closed) Log.i("OriginCache", "read-ahead interrupted");
            } finally {
                synchronized (this) { filling = false; }
            }
        }
    }

    private static final class StartupVideo {
        final long start;
        final byte[] bytes;
        private final int aheadLimit;
        private int available;
        private int served;
        private boolean finished;
        private OpeningRange tail;

        StartupVideo(long start, int length) {
            this(start, length, 0);
        }

        StartupVideo(long start, int length, int aheadLimit) {
            this.start = start;
            bytes = new byte[length];
            this.aheadLimit = aheadLimit;
        }

        synchronized int readAllowance(int offset, int length) throws IOException {
            while (!finished && aheadLimit > 0 && offset >= served + aheadLimit) awaitBytes();
            if (finished) return 0;
            int end = aheadLimit == 0 ? length : Math.min(length, served + aheadLimit);
            return Math.min(65536, end - offset);
        }

        synchronized void publish(int count) {
            available = count;
            notifyAll();
        }

        synchronized void finish() {
            finished = true;
            notifyAll();
        }

        synchronized boolean keepTail(OpeningRange opening) {
            if (finished) return false;
            tail = opening;
            return true;
        }

        synchronized void close() {
            finish();
            if (tail != null) {
                tail.close();
                tail = null;
            }
        }

        synchronized OpeningRange takeTail() throws IOException {
            while (!finished) awaitBytes();
            OpeningRange opening = tail;
            tail = null;
            return opening;
        }

        private void awaitBytes() throws IOException {
            try { wait(); }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }
        }

        long write(OutputStream out, long at, long end) throws IOException {
            if (at < start || at >= start + bytes.length || at > end) return at;
            int offset = (int) (at - start);
            int limit = (int) Math.min(bytes.length, end - start + 1);
            while (offset < limit) {
                int count;
                synchronized (this) {
                    if (aheadLimit > 0 && offset >= served + aheadLimit) return start + offset;
                    while (available <= offset && !finished) awaitBytes();
                    count = Math.min(available, limit) - offset;
                }
                if (count <= 0) break;
                out.write(bytes, offset, count);
                offset += count;
                if (aheadLimit > 0) synchronized (this) {
                    served = Math.max(served, offset);
                    notifyAll();
                }
            }
            return start + offset;
        }
    }

    private static String line(InputStream in) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        for (int i = 0; i < 8192; i++) {
            int ch = in.read();
            if (ch == -1) throw new EOFException();
            if (ch == '\n') return bytes.toString("US-ASCII").trim();
            if (ch != '\r') bytes.write(ch);
        }
        throw new IOException("oversized header");
    }

    private static void head(OutputStream out, String value) throws IOException {
        out.write((value + "\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
    }

    private static void serve(Socket socket) {
        try (Socket connection = socket) {
            connection.setSoTimeout(4000);
            InputStream in = new BufferedInputStream(connection.getInputStream());
            OutputStream out = connection.getOutputStream();
            String[] request = line(in).split(" ");
            Entry entry = active;
            if (request.length != 3 || entry == null || !request[1].equals("/" + entry.key)) {
                head(out, "HTTP/1.1 404 Not Found\r\nContent-Length: 0");
                return;
            }
            boolean headOnly = request[0].equals("HEAD");
            if (!headOnly && !request[0].equals("GET")) return;
            String range = null;
            for (int i = 0; i < 48; i++) {
                String field = line(in);
                if (field.isEmpty()) break;
                if (field.regionMatches(true, 0, "Range:", 0, 6)) range = field.substring(6).trim();
            }
            long start = 0, end = Long.MAX_VALUE;
            boolean follow = true;
            if (range != null) {
                Matcher matcher = REQUEST_RANGE.matcher(range);
                if (!matcher.matches()) {
                    redirect(out, entry);
                    return;
                }
                start = Long.parseLong(matcher.group(1));
                if (!matcher.group(2).isEmpty()) {
                    end = Long.parseLong(matcher.group(2));
                    follow = end - start > 4L * CHUNK;
                }
            }
            if (entry.coldStartup != null) {
                serveCold(out, entry, range != null, headOnly, start, end);
                return;
            }
            long index = start / CHUNK;
            byte[] data;
            try {
                if (entry.size == 0) entry.chunk(0);
                if (start >= entry.size || end < start) {
                    head(out, "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */"
                            + entry.size + "\r\nContent-Length: 0");
                    return;
                }
                data = headOnly ? null : entry.resumeReady ? entry.readStored(index) : entry.chunk(index);
            } catch (IOException e) {
                redirect(out, entry);
                return;
            }
            end = Math.min(end, entry.size - 1);
            String response = range == null ? "HTTP/1.1 200 OK" :
                    "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes " + start + "-" + end + "/" + entry.size;
            head(out, response + "\r\nAccept-Ranges: bytes\r\nContent-Type: " + entry.type
                    + "\r\nContent-Length: " + (end - start + 1));
            if (headOnly) return;
            long at = start;
            while (at <= end && !entry.closed && !entry.failed) {
                if (entry.resumeReady && data == null) {
                    at = entry.streamMiss(out, at, end);
                    if (at <= end && !entry.closed && !entry.failed) data = entry.readStored(at / CHUNK);
                    continue;
                }
                if (follow && !entry.resumeReady) {
                    entry.cursor = at / CHUNK;
                    entry.requestFill();
                }
                int offset = (int) (at % CHUNK);
                int count = (int) Math.min(data.length - offset, end - at + 1);
                out.write(data, offset, count);
                at += count;
                if (at <= end) data = entry.resumeReady ? entry.readStored(at / CHUNK) : entry.chunk(at / CHUNK);
            }
        } catch (IOException | IllegalArgumentException ignored) {
            // VLC closes a range whenever it seeks and reconnects as needed.
        }
    }

    private static void serveCold(OutputStream out, Entry entry, boolean ranged, boolean headOnly,
                                  long start, long end) throws IOException {
        MkvStartup layout = entry.coldStartup.join();
        if ((layout == null && !entry.coldPassThrough) || entry.closed || entry.failed) {
            redirect(out, entry);
            return;
        }
        end = Math.min(end, entry.size - 1);
        if (start > end) {
            head(out, "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */"
                    + entry.size + "\r\nContent-Length: 0");
            return;
        }
        String response = ranged ? "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes "
                + start + "-" + end + "/" + entry.size : "HTTP/1.1 200 OK";
        head(out, response + "\r\nAccept-Ranges: bytes\r\nContent-Type: " + entry.type
                + "\r\nContent-Length: " + (end - start + 1));
        if (headOnly) return;
        if (layout == null) {
            long at = start;
            try (OpeningRange opening = entry.takeOpening()) {
                if (opening != null && start < opening.prefix.length) {
                    int count = (int) (Math.min(end + 1, opening.prefix.length) - start);
                    out.write(opening.prefix, (int) start, count);
                    at += count;
                    if (at <= Math.min(end, opening.last))
                        at = entry.pipe(out, opening.input, at, Math.min(end, opening.last));
                }
            }
            while (at <= end && !entry.closed && !entry.failed) at = entry.streamMiss(out, at, end);
            return;
        }
        long at = layout.write(out, start, end + 1);
        StartupVideo video = entry.coldVideo;
        if (entry.coldIndex != null && start >= video.start + video.bytes.length &&
                start < entry.coldIndex.start) video.close();
        at = video.write(out, at, end);
        if (start > 0 && at == video.start + video.bytes.length && at <= end) {
            try (OpeningRange tail = video.takeTail()) {
                if (tail != null) {
                    Log.i("OriginCache", "continuing startup range at byte " + at);
                    at = entry.pipe(out, tail.input, at, Math.min(tail.last, end));
                }
            }
        }
        if (entry.coldIndex != null) at = entry.coldIndex.write(out, at, end);
        StartupVideo target = entry.coldTarget;
        if (target != null && at >= target.start && at < target.start + target.bytes.length) {
            at = target.write(out, at, end);
            if (at == target.start + target.bytes.length && at <= end) {
                try (OpeningRange tail = target.takeTail()) {
                    if (tail != null) at = entry.pipe(out, tail.input, at, Math.min(tail.last, end));
                }
            }
        }
        while (at <= end && !entry.closed && !entry.failed) at = entry.streamMiss(out, at, end);
    }

    private static void redirect(OutputStream out, Entry entry) throws IOException {
        Log.i("OriginCache", "range cache bypassed");
        head(out, "HTTP/1.1 307 Temporary Redirect\r\nLocation: "
                + new URL(entry.source).toExternalForm() + "\r\nContent-Length: 0");
    }
}
