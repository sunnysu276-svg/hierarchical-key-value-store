#ifndef SP_H
#define SP_H

#include <stdio.h>
#include <sys/types.h>

typedef struct {
  char *buf;
  size_t len;
  enum { CREATE, STORE, DELETE, FETCH, KILL, UPDATE, UNKNOWN } type;
} Command;

typedef struct {
  char *key;
  size_t key_len;

  char *value;
  size_t value_len;
} KeyValueArgs;

typedef struct {
  char *hash;
  size_t hash_len;

  char *key;
  size_t key_len;
} FetchArgs;

typedef struct {
  char *command_fifo;
  size_t command_fifo_len;

  char *reply_fifo;
  size_t reply_fifo_len;
} CreateArgs;

typedef struct {
  char *hash;
  size_t hash_len;

  char *value;
  size_t value_len;
} FoundArgs;

// local table (linked list)
typedef struct KVPair {
  char *key;
  char *value;

  size_t key_len;
  size_t value_len;

  struct KVPair* next;
} KVPair;

typedef struct {
    char *buf;
    size_t len;
    size_t cap;
} InputBuffer;

typedef struct Child {
  pid_t pid;

  int write_fd; // parent -> child
  int read_fd;  // child -> parent

  InputBuffer input;

  struct Child* next;
} Child;

typedef enum {
  INTERNAL_LOOKUP,
  INTERNAL_FOUND,
  INTERNAL_UNKNOWN
} InternalCommandType;

typedef struct {
  InternalCommandType type;
  char *buf;
  size_t len;
} InternalCommand;

typedef enum {
    PENDING_FROM_CHILD,
    PENDING_FROM_LOCAL
} PendingSourceType;

typedef struct PendingLookup {
  PendingSourceType source_type;
  char *hash;
  size_t hash_len;

  int source_fd;
  struct PendingLookup *next;
} PendingLookup;

typedef struct ConsultantRun {
    pid_t pid;

    int write_fd;
    int read_fd;

    InputBuffer input;

    char *hash;
    size_t hash_len;

    PendingSourceType source_type;
    int source_fd;

    char *key;
    size_t key_len;

    struct ConsultantRun *next;
} ConsultantRun;

int command_handler(Command *cmd);
int create_handler(char *buf, size_t len);
int store_handler(char *buf, size_t len);
int delete_handler(char *buf, size_t len);
int fetch_handler(char *buf, size_t len);
int kill_handler(char *buf, size_t len);
int update_handler(char *buf, size_t len);

#endif // SP_H