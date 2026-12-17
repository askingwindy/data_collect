"""Stream validation for gzip-compressed tar archives."""
import gzip


class StrictGzipReader:
    """Validate compressed EOF/CRC and conventional two-block tar terminator."""
    def __init__(self, raw):
        self.stream=gzip.GzipFile(fileobj=raw, mode='rb')
        self.tail=b''
        self.bytes=0

    def read(self,n=-1):
        body=self.stream.read(n)
        self.bytes+=len(body)
        self.tail=(self.tail+body)[-1024:]
        return body

    def finish(self):
        while self.read(65536):
            pass
        if self.bytes<1024 or self.tail!=b'\0'*1024:
            raise ValueError('Missing conventional complete tar end blocks')
