import socket
import sys
import time

print("================================", flush=True)
print("TinyFlow Worker started", flush=True)
print("Hostname:", socket.gethostname(), flush=True)
print("================================", flush=True)

time.sleep(30)

print("Worker finished", flush=True)

sys.exit(0)