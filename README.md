# Hierarchical Key–Value Store

**NTU System Programming — HW2 | C · POSIX IPC · Multi-process Programming**

A course project implementing a hierarchical, multi-process key–value system in C. Processes maintain local key–value tables, communicate through pipes and named FIFOs, and use an event-driven loop based on `poll()` to manage commands and asynchronous lookup responses.

## Overview

The program organizes key–value storage across a hierarchy of processes. Each node can store and remove local entries, create child nodes, and request values. When a key is not found locally, the lookup is forwarded toward the parent; the root can consult an external helper process. Responses are tracked and routed back to their requesters.

This project emphasizes **process management, inter-process communication, event-driven I/O, dynamic memory management, and resource cleanup**.

## Key Features

- **Hierarchical process creation:** spawn child nodes with `fork()` and `execv()`, and manage parent–child communication using anonymous pipes.
- **Named FIFO interfaces:** use separate command and reply FIFOs for child nodes.
- **Event-driven I/O:** monitor command inputs, child responses, and consultant processes through `poll()`.
- **Local key–value operations:** implement `store`, `delete`, and `fetch` with dynamically allocated key–value records.
- **Lookup forwarding:** track pending requests and forward missing-key lookups through the process hierarchy.
- **External consultant integration:** invoke an external helper for root-level misses, with bookkeeping for pending responses.
- **Robust input handling:** buffer partial input, parse line-delimited commands, and handle dynamically sized messages.
- **Lifecycle management:** support child termination, process cleanup, file descriptor management, and release of allocated resources.

## Architecture

```text
                        Root process
                     (local key–value table)
                               |
                    parent / child pipes
                               |
                 +-------------+-------------+
                 |                           |
             Child node A                Child node B
           (local KV table)            (local KV table)
                 |
            Further child nodes

    Child command/reply interfaces: named FIFOs
    Root-level lookup fallback: external consultant program
    Event dispatch: poll()
```

The diagram is conceptual: the hierarchy depends on commands received at runtime.

## Implemented Commands

| Command | Purpose |
| --- | --- |
| `create` | Create a child process and its communication interface. |
| `store` | Insert or update a local key–value entry. |
| `delete` | Remove a local entry. |
| `fetch` | Find a value locally or initiate a hierarchical lookup. |
| `update` | Change the path of the external consultant executable (if valid). |
| `kill` | Shut down a node and clean up its descendants/resources. |

The exact command format, input protocol, and external consultant behavior are defined by the course assignment and its testing environment.

## Technologies

- **Language:** C
- **Process management:** `fork()`, `execv()`, `waitpid()`, signals
- **IPC:** `pipe()`, `mkfifo()`, file descriptors
- **I/O multiplexing:** `poll()`
- **Memory and data structures:** dynamically sized input buffers, linked lists, pending-request tracking
- **Build system:** GNU Make and GCC

## Build

On a POSIX-compatible development environment with GCC and Make:

```bash
make
```

The provided Makefile generates two executables:

- `server` — the required submission executable.
- `sp` — a copy used when spawning child nodes via `execv("./sp", ...)`.

Clean generated binaries with:

```bash
make clean
```

### Running and testing

The root program expects the `JUDGE_CONSULTANT` environment variable to point to a compatible external consultant executable. The original course's judge and consultant tools are **not included** in this portfolio repository.

For that reason, a standalone checkout can be **compiled**, but reproducing the full course test suite requires the authorized assignment test environment and supporting executables. The Makefile's `make test` target also references course-provided judge assets not included here.

## What I Practiced

This assignment strengthened my understanding of how independently executing processes coordinate through file descriptors and structured messages. Particularly challenging aspects included tracking outstanding lookups, handling fragmented input without blocking other work, managing child/consultant lifecycles, and preventing resource leaks across error paths.

## Attribution

Developed as an **undergraduate System Programming course assignment at National Taiwan University**. The assignment specification, testing infrastructure, and any provided starter materials belong to the course staff. This repository is presented as coursework, not as an independently designed production key–value database or a security-reviewed implementation.

> **Academic integrity:** The full solution should remain private unless the course staff explicitly permits public sharing.
