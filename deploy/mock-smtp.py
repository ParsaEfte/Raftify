"""Development-only SMTP sink. Discard bodies and log only the delivery ID."""
import email.parser
import socketserver
import re


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.connection.settimeout(20)
        self.wfile.write(b"220 raftify mock\r\n")
        while line := self.rfile.readline(1024):
            verb = line.split(b" ", 1)[0].strip().upper()
            if verb == b"QUIT":
                self.wfile.write(b"221 bye\r\n")
                return
            if verb == b"DATA":
                self.wfile.write(b"354 end with dot\r\n")
                data = bytearray()
                while len(data) < 150000:
                    part = self.rfile.readline(1024)
                    if not part:
                        return
                    if part == b".\r\n":
                        break
                    data.extend(part)
                else:
                    return
                msg = email.parser.BytesHeaderParser().parsebytes(data)
                ident = msg.get("Message-ID", "")
                if not re.fullmatch(r"<[a-f0-9]{32}@raftify\.invalid>", ident):
                    self.wfile.write(b"550 invalid delivery id\r\n")
                    return
                print("accepted", ident, flush=True)
            self.wfile.write(b"250 ok\r\n")


with socketserver.ThreadingTCPServer(("", 1025), Handler) as server:
    server.serve_forever()
