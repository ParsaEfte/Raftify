package raftify;

import com.google.protobuf.ByteString;
import com.google.protobuf.MessageLite;
import raftify.wire.Disk;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.nio.file.*;
import java.security.*;
import java.util.Arrays;
import static java.nio.file.StandardOpenOption.*;

// One writer, one atomic image. A failed publication is fatal to the running voter.
class Store implements AutoCloseable {
    private final Path dir, file;
    private final FileChannel lock;

    Store(Path dir) throws IOException {
        this.dir = dir;
        file = dir.resolve("state");
        Files.createDirectories(dir);
        lock = FileChannel.open(dir.resolve("lock"), CREATE, WRITE);
        try {
            if (lock.tryLock() == null) throw new IOException("directory in use");
        } catch (Exception e) {
            lock.close();
            throw e;
        }
    }

    static ByteString digest(MessageLite value) {
        try {
            return ByteString.copyFrom(MessageDigest.getInstance("SHA-256").digest(value.toByteArray()));
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    Disk load(String id, String configuration, boolean bootstrap) throws IOException {
        if (Files.notExists(file) && bootstrap && Files.notExists(dir.resolve("initialized"))) {
            save(Disk.newBuilder().setId(id).setConfiguration(configuration).build());
        }
        byte[] data = Files.readAllBytes(file);
        if (data.length < 32) throw new IOException("truncated state");
        Disk disk = Disk.parseFrom(Arrays.copyOfRange(data, 32, data.length));
        if (!digest(disk).equals(ByteString.copyFrom(data, 0, 32))
                || !id.equals(disk.getId()) || !configuration.equals(disk.getConfiguration()))
            throw new IOException("corrupt or mismatched state");
        if (Files.notExists(dir.resolve("initialized"))) {
            Files.createFile(dir.resolve("initialized"));
            syncDirectory();
        }
        return disk;
    }

    void save(Disk state) throws IOException {
        Path tmp = dir.resolve("state.tmp");
        try (FileChannel out = FileChannel.open(tmp, CREATE, TRUNCATE_EXISTING, WRITE)) {
            ByteBuffer data = ByteBuffer.wrap(digest(state).concat(state.toByteString()).toByteArray());
            while (data.hasRemaining()) out.write(data);
            out.force(true);
        }
        publish(tmp);
        syncDirectory();
    }

    void publish(Path tmp) throws IOException {
        Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    private void syncDirectory() throws IOException {
        try (FileChannel directory = FileChannel.open(dir, READ)) {
            directory.force(true);
        }
    }

    public void close() throws IOException { lock.close(); }
}
