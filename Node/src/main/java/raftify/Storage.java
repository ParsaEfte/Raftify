package raftify;

import java.io.IOException;
import raftify.wire.Disk;

interface Storage {
  Disk load(String id, String configuration, boolean bootstrap) throws IOException;

  void save(Disk state) throws IOException;
}
