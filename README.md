# Distributed Backup and Recovery System

A C++17 distributed backup and recovery system using fixed-size chunking (4 MiB), SHA-256 content-addressable storage, gRPC communication, RocksDB metadata persistence, and replicated storage across Dockerized nodes.

> **Status:** Phase 1 (Project initialization & CMake skeleton).

## Build (Local)

```bash
cmake -S . -B build -G Ninja
cmake --build build
ctest --test-dir build --output-on-failure
```
