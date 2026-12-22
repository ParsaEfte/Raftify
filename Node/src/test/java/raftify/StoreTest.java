package raftify;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.io.IOException;
import java.nio.file.*;
import java.nio.channels.OverlappingFileLockException;
import static org.junit.jupiter.api.Assertions.*;

class StoreTest {
    @TempDir Path dir;

    @Test void restartIdentityAndCorruption() throws Exception {
        try (Store store = new Store(dir)) {
            assertThrows(IOException.class, () -> store.load("a", "ab", false));
            var state = store.load("a", "ab", true);
            store.save(state.toBuilder().setTerm(8).setVotedFor("b").build());
            assertThrows(OverlappingFileLockException.class, () -> new Store(dir));
        }
        try (Store store = new Store(dir)) {
            assertEquals("b", store.load("a", "ab", false).getVotedFor());
            assertThrows(IOException.class, () -> store.load("a", "ac", true));
            assertThrows(IOException.class, () -> store.load("b", "ab", true));
            Files.write(dir.resolve("state"), new byte[40]);
            assertThrows(IOException.class, () -> store.load("a", "ab", true));
            Files.delete(dir.resolve("state"));
            assertThrows(IOException.class, () -> store.load("a", "ab", true));
        }
    }
}
