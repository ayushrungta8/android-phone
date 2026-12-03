package app.stremioorigin.phone;

import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;

/** A byte-position-preserving view of optional Matroska metadata for the video engine. */
final class MkvStartup {
    private static final long EBML = 0x1a45dfa3;
    private static final long SEGMENT = 0x18538067;
    private static final long SEEK_HEAD = 0x114d9b74;
    private static final long SEEK = 0x4dbb;
    private static final long SEEK_ID = 0x53ab;
    private static final long SEEK_POSITION = 0x53ac;
    private static final long CUES = 0x1c53bb6b;
    private static final long ATTACHMENTS = 0x1941a469;
    private static final long TAGS = 0x1254c367;
    private static final long CLUSTER = 0x1f43b675;
    private static final long CRC32 = 0xbf;
    private static final int MIN_ATTACHMENTS = 4 << 20;
    private static final byte[] ZEROES = new byte[65536];

    private final byte[] opening;
    private final byte[] voidHeader;
    final long afterAttachments;
    final long cues;

    private MkvStartup(byte[] opening, byte[] voidHeader, long afterAttachments, long cues) {
        this.opening = opening;
        this.voidHeader = voidHeader;
        this.afterAttachments = afterAttachments;
        this.cues = cues;
    }

    /** Send only the synthetic bytes inside the requested range, with an exclusive end. */
    long write(OutputStream out, long start, long end) throws IOException {
        end = Math.min(end, afterAttachments);
        if (start < 0 || start >= end) return start;
        if (start < opening.length) {
            int count = (int) (Math.min(end, opening.length) - start);
            out.write(opening, (int) start, count);
            start += count;
        }
        long headerEnd = opening.length + voidHeader.length;
        if (start < end && start < headerEnd) {
            int count = (int) (Math.min(end, headerEnd) - start);
            out.write(voidHeader, (int) (start - opening.length), count);
            start += count;
        }
        while (start < end) {
            int count = (int) Math.min(end - start, ZEROES.length);
            out.write(ZEROES, 0, count);
            start += count;
        }
        return start;
    }

    static MkvStartup inspect(byte[] prefix, long size) {
        Element ebml = Element.read(prefix, 0);
        if (ebml == null || ebml.id != EBML || ebml.end >= prefix.length) return null;
        Element segment = Element.read(prefix, (int) ebml.end);
        if (segment == null || segment.id != SEGMENT ||
                (segment.end >= 0 && segment.end > size)) return null;
        long limit = segment.end < 0 ? size : segment.end;
        ArrayList<Element> heads = new ArrayList<>();
        for (int at = segment.payload; at < prefix.length && at < limit;) {
            Element item = Element.read(prefix, at);
            if (item == null || item.end > limit || item.id == CLUSTER || item.id == CRC32) return null;
            if (item.id == ATTACHMENTS) {
                if (item.end < 0 || item.end - item.payload < MIN_ATTACHMENTS || item.end >= limit)
                    return null;
                byte[] opening = Arrays.copyOf(prefix, at);
                long cues = -1;
                for (Element head : heads) {
                    long offset = readSeekHead(opening, head, segment.payload, limit);
                    if (offset == -2) return null;
                    if (offset >= item.end) cues = offset;
                }
                byte[] replacement = voidHeader(item.end - at);
                return replacement == null ? null : new MkvStartup(opening, replacement, item.end, cues);
            }
            if (item.end < 0 || item.end > prefix.length) return null;
            if (item.id == SEEK_HEAD) heads.add(item);
            at = (int) item.end;
        }
        return null;
    }

    private static long readSeekHead(byte[] bytes, Element head, int base, long limit) {
        long cues = -1;
        for (int at = head.payload; at < head.end;) {
            Element entry = Element.read(bytes, at);
            if (!within(entry, head) || entry.id == CRC32) return -2;
            if (entry.id == SEEK) {
                long id = 0, position = -1;
                for (int offset = entry.payload; offset < entry.end;) {
                    Element child = Element.read(bytes, offset);
                    if (!within(child, entry)) return -2;
                    int length = (int) (child.end - child.payload);
                    if (length > 0 && ((child.id == SEEK_ID && length <= 4) ||
                            (child.id == SEEK_POSITION && length <= 8))) {
                        long value = 0;
                        for (int i = child.payload; i < child.end; i++) value = value * 256 + (bytes[i] & 255);
                        if (child.id == SEEK_ID) id = value;
                        else position = value;
                    }
                    offset = (int) child.end;
                }
                if (id == ATTACHMENTS || id == TAGS) {
                    byte[] header = voidHeader(entry.end - at);
                    if (header == null) return -2;
                    System.arraycopy(header, 0, bytes, at, header.length);
                    Arrays.fill(bytes, at + header.length, (int) entry.end, (byte) 0);
                }
                if (id == CUES && position >= 0 && position < limit - base) cues = base + position;
            }
            at = (int) entry.end;
        }
        return cues;
    }

    private static boolean within(Element entry, Element container) {
        return entry != null && entry.end >= 0 && entry.end <= container.end;
    }

    static int cuesLength(byte[] bytes) {
        Element cues = Element.read(bytes, 0);
        return cues != null && cues.id == CUES && cues.end > cues.payload &&
                cues.end <= bytes.length ? (int) cues.end : -1;
    }

    private static byte[] voidHeader(long length) {
        for (int width = 1; width <= 8; width++) {
            long payload = length - 1 - width;
            long marker = 1L << (width * 7);
            if (payload < 0 || payload >= marker - 1) continue;
            long encoded = marker | payload;
            byte[] header = new byte[width + 1];
            header[0] = (byte) 0xec;
            for (int i = width; i > 0; i--, encoded >>>= 8) header[i] = (byte) encoded;
            return header;
        }
        return null;
    }

    private static final class Element {
        final long id, end;
        final int payload;

        private Element(long id, int payload, long end) {
            this.id = id;
            this.payload = payload;
            this.end = end;
        }

        static Element read(byte[] bytes, int at) {
            if (at < 0 || at >= bytes.length) return null;
            int idWidth = width(bytes[at]);
            int lengthAt = at + idWidth;
            if (idWidth > 4 || lengthAt >= bytes.length) return null;
            int lengthWidth = width(bytes[lengthAt]);
            int payload = lengthAt + lengthWidth;
            if (lengthWidth > 8 || payload > bytes.length) return null;
            long id = 0;
            for (int i = at; i < lengthAt; i++) id = id * 256 + (bytes[i] & 255);
            long marker = 1L << (lengthWidth * 7);
            long length = bytes[lengthAt] & (255 >> lengthWidth);
            for (int i = lengthAt + 1; i < payload; i++) length = length * 256 + (bytes[i] & 255);
            return new Element(id, payload, length == marker - 1 ? -1 : payload + length);
        }

        private static int width(byte b) {
            return Integer.numberOfLeadingZeros(b & 255) - 23;
        }
    }
}
