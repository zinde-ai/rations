---
status: started
with: ahmetasik
---
# Limit open connections on the metrics port

> The metrics port of a pod holds only a small, fixed number of connections at once, so that whoever can reach it cannot use up the open files or memory that the server shares with its gRPC port.
