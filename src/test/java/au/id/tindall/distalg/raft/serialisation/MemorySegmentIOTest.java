package au.id.tindall.distalg.raft.serialisation;

import au.id.tindall.distalg.raft.log.Term;
import au.id.tindall.distalg.raft.log.entries.StateMachineCommandEntry;
import au.id.tindall.distalg.raft.util.RandomTestUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.IntStream;

import static au.id.tindall.distalg.raft.util.RandomTestUtil.randomByteArray;
import static au.id.tindall.distalg.raft.util.RandomTestUtil.randomMap;
import static au.id.tindall.distalg.raft.util.RandomTestUtil.randomSet;
import static au.id.tindall.distalg.raft.util.RandomTestUtil.randomStringValue;
import static org.assertj.core.api.Assertions.assertThat;

class MemorySegmentIOTest {

    private Arena arena;
    private MemorySegment segment;
    private MemorySegmentIO streamingIO;

    @BeforeEach
    void setUp() {
        arena = Arena.ofConfined();
        segment = arena.allocate(16_384);
        streamingIO = MemorySegmentIO.wrap(new TestIDSerializer(), segment);
    }

    @AfterEach
    void tearDown() {
        arena.close();
    }

    @Test
    void writeThenReadInt() {
        int value = ThreadLocalRandom.current().nextInt();
        streamingIO.writeInteger(value);
        assertThat(streamingIO.readInteger()).isEqualTo(value);
    }

    @Test
    void writeThenReadLong() {
        long value = ThreadLocalRandom.current().nextLong();
        streamingIO.writeLong(value);
        assertThat(streamingIO.readLong()).isEqualTo(value);
    }

    @Test
    void writeThenReadDouble() {
        double value = ThreadLocalRandom.current().nextDouble();
        streamingIO.writeDouble(value);
        assertThat(streamingIO.readDouble()).isEqualTo(value);
    }

    @Test
    void writeThenReadBoolean() {
        streamingIO.writeBoolean(true);
        streamingIO.writeBoolean(false);
        assertThat(streamingIO.readBoolean()).isTrue();
        assertThat(streamingIO.readBoolean()).isFalse();
    }

    @Test
    void writeThenReadString() {
        String value = UUID.randomUUID().toString();
        streamingIO.writeString(value);
        assertThat(streamingIO.readString()).isEqualTo(value);
    }

    @Test
    void writeThenReadBytesIncludingEmpty() {
        byte[] value = randomByteArray();
        streamingIO.writeBytes(value);
        streamingIO.writeBytes(new byte[0]);
        assertThat(streamingIO.readBytes()).isEqualTo(value);
        assertThat(streamingIO.readBytes()).isEmpty();
    }

    @Test
    void writeThenReadIdentifier() {
        String value = UUID.randomUUID().toString();
        streamingIO.writeIdentifier(value);
        assertThat((String) streamingIO.readIdentifier()).isEqualTo(value);
    }

    @Test
    void writeThenReadCollectionsAndNullable() {
        List<Long> list = IntStream.range(0, 30).mapToLong(ignored -> ThreadLocalRandom.current().nextLong()).boxed().toList();
        Set<String> set = randomSet(20, r -> randomStringValue(r, 12));
        Map<String, Integer> map = randomMap(20, r -> randomStringValue(12), RandomTestUtil::randomIntValue);

        streamingIO.writeList(list, StreamingOutput::writeLong);
        streamingIO.writeSet(set, StreamingOutput::writeString);
        streamingIO.writeMap(map, StreamingOutput::writeString, StreamingOutput::writeInteger);
        streamingIO.writeNullable("present", StreamingOutput::writeString);
        streamingIO.writeNullable(null, StreamingOutput::writeString);

        assertThat(streamingIO.readList(ArrayList::new, StreamingInput::readLong)).isEqualTo(list);
        assertThat(streamingIO.readSet(HashSet::newHashSet, StreamingInput::readString)).isEqualTo(set);
        assertThat(streamingIO.readMap(HashMap::new, StreamingInput::readString, StreamingInput::readInteger)).isEqualTo(map);
        assertThat(streamingIO.readNullable(StreamingInput::readString)).isEqualTo("present");
        assertThat(streamingIO.readNullable(StreamingInput::readString)).isNull();
    }

    @Test
    void wireCompatibleWithByteBufferIO() {
        StateMachineCommandEntry entry = new StateMachineCommandEntry(new Term(7), 42, 10, 11, randomByteArray());

        MemorySegmentIO segOut = MemorySegmentIO.wrap(IntegerIDSerializer.INSTANCE, segment, 128);
        segOut.writeStreamable(entry);
        long bytesWritten = segOut.getWritePosition() - 128;

        ByteBufferIO bbIn = ByteBufferIO.wrap(IntegerIDSerializer.INSTANCE, segment.asSlice(128, bytesWritten).asByteBuffer());
        StateMachineCommandEntry readByByteBuffer = bbIn.readStreamable();
        assertThat(readByByteBuffer).usingRecursiveComparison().isEqualTo(entry);

        ByteBufferIO bbOut = ByteBufferIO.elastic(IntegerIDSerializer.INSTANCE);
        bbOut.writeStreamable(entry);
        byte[] encoded = bbOut.contentAsBytes();

        MemorySegment copySeg = MemorySegment.ofArray(encoded);
        StateMachineCommandEntry readBySegment = MemorySegmentIO.wrap(IntegerIDSerializer.INSTANCE, copySeg).readStreamable();
        assertThat(readBySegment).usingRecursiveComparison().isEqualTo(entry);
    }

    private static class TestIDSerializer implements IDSerializer {
        @Override
        public void writeId(Object id, StreamingOutput streamingOutput) {
            streamingOutput.writeString(id.toString());
        }

        @Override
        @SuppressWarnings("unchecked")
        public <T> T readId(StreamingInput streamingInput) {
            return (T) streamingInput.readString();
        }
    }
}
