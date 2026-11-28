package au.id.tindall.distalg.raft.serialisation;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteOrder;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;

/**
 * {@link StreamingInput} and {@link StreamingOutput} implementation operating directly on an FFM
 * {@link MemorySegment} using big-endian wire encoding compatible with {@link ByteBufferIO}.
 */
public class MemorySegmentIO implements StreamingOutput, StreamingInput {

    private static final Charset CHARSET = StandardCharsets.UTF_8;
    private static final ValueLayout.OfInt INT_BE = ValueLayout.JAVA_INT_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);
    private static final ValueLayout.OfLong LONG_BE = ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);
    private static final ValueLayout.OfDouble DOUBLE_BE = ValueLayout.JAVA_DOUBLE_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);

    private final IDSerializer idSerializer;
    private final MemorySegment segment;
    private long readPosition;
    private long writePosition;

    public static MemorySegmentIO wrap(IDSerializer idSerializer, MemorySegment segment) {
        return new MemorySegmentIO(idSerializer, segment, 0L);
    }

    public static MemorySegmentIO wrap(IDSerializer idSerializer, MemorySegment segment, long initialPosition) {
        return new MemorySegmentIO(idSerializer, segment, initialPosition);
    }

    private MemorySegmentIO(IDSerializer idSerializer, MemorySegment segment, long initialPosition) {
        this.idSerializer = idSerializer;
        this.segment = segment;
        this.readPosition = initialPosition;
        this.writePosition = initialPosition;
    }

    public long getReadPosition() {
        return readPosition;
    }

    public void setReadPosition(long readPosition) {
        this.readPosition = readPosition;
    }

    public long getWritePosition() {
        return writePosition;
    }

    public void setWritePosition(long writePosition) {
        this.writePosition = writePosition;
    }

    @Override
    public void writeBoolean(boolean value) {
        segment.set(ValueLayout.JAVA_BYTE, writePosition, (byte) (value ? 1 : 0));
        writePosition += Byte.BYTES;
    }

    @Override
    public void writeInteger(int value) {
        segment.set(INT_BE, writePosition, value);
        writePosition += Integer.BYTES;
    }

    @Override
    public void writeLong(long value) {
        segment.set(LONG_BE, writePosition, value);
        writePosition += Long.BYTES;
    }

    @Override
    public void writeDouble(double value) {
        segment.set(DOUBLE_BE, writePosition, value);
        writePosition += Double.BYTES;
    }

    @Override
    public void writeString(String value) {
        writeBytes(value.getBytes(CHARSET));
    }

    @Override
    public void writeBytes(byte[] value) {
        writeInteger(value.length);
        if (value.length > 0) {
            MemorySegment.copy(value, 0, segment, ValueLayout.JAVA_BYTE, writePosition, value.length);
            writePosition += value.length;
        }
    }

    @Override
    public void writeIdentifier(Object value) {
        idSerializer.writeId(value, this);
    }

    @Override
    public boolean readBoolean() {
        boolean result = segment.get(ValueLayout.JAVA_BYTE, readPosition) == 1;
        readPosition += Byte.BYTES;
        return result;
    }

    @Override
    public int readInteger() {
        int result = segment.get(INT_BE, readPosition);
        readPosition += Integer.BYTES;
        return result;
    }

    @Override
    public long readLong() {
        long result = segment.get(LONG_BE, readPosition);
        readPosition += Long.BYTES;
        return result;
    }

    @Override
    public double readDouble() {
        double result = segment.get(DOUBLE_BE, readPosition);
        readPosition += Double.BYTES;
        return result;
    }

    @Override
    public String readString() {
        return new String(readBytes(), CHARSET);
    }

    @Override
    public byte[] readBytes() {
        int length = readInteger();
        byte[] bytes = new byte[length];
        if (length > 0) {
            MemorySegment.copy(segment, ValueLayout.JAVA_BYTE, readPosition, bytes, 0, length);
            readPosition += length;
        }
        return bytes;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> T readIdentifier() {
        return (T) idSerializer.readId(this);
    }
}
