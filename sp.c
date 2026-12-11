#include "sp.h"

#include <stdio.h>
#include <stdlib.h>
#include <stdbool.h>
#include <unistd.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <errno.h>
#include <string.h>
#include <limits.h>
#include <signal.h>
#include <sys/wait.h>
#include <sys/types.h>
#include <poll.h>

static int ensure_capacity(char **buf, size_t *cap, size_t needed);
static int append_input(int fd, InputBuffer *input);
static int pop_line(InputBuffer *input, char **line_out);
static int classify_command(char *line, Command *cmd);
static int classify_internal_command(char *line, InternalCommand *cmd);
static int parse_store_args(char *buf, size_t len, KeyValueArgs *args);
static int parse_fetch_args(char *buf, size_t len, FetchArgs *args);
static int parse_create_args(char *buf, size_t len, CreateArgs *args);
static int parse_found_args(char* buf, size_t len, FoundArgs *args);
static int parse_fd_arg(const char *str, int *fd_out);
static int write_all(int fd, const char *buf, size_t len);
static int add_pending_lookup(const char *hash, size_t hash_len, PendingSourceType source_type, int source_fd);
static int take_pending_lookup(const char *hash, size_t hash_len, PendingSourceType *source_type_out, int *source_fd_out);
static int handle_lookup(char *buf, size_t len, int source_write_fd);
static int handle_found(char *buf, size_t len);
static KVPair *find_pair(const char *key, size_t key_len);
static void free_local_table(void);
static size_t count_children(void);
static size_t count_consultants(void);
static int build_pollfds(int command_fd, struct pollfd **pfds_out, Child ***child_map_out, ConsultantRun ***consult_map_out, nfds_t *nfds_out);
static int start_consultant(const char *path, pid_t *pid_out, int *write_fd_out, int *read_fd_out);
static int start_consultant_lookup(const char *hash, size_t hash_len, const char *key, size_t key_len, PendingSourceType source_type, int source_fd);
static int restart_consultant_run(ConsultantRun *run);
static void remove_consultant_run(ConsultantRun *target);
static int handle_consultant_event(ConsultantRun *run);
static void remove_child(Child *target);
static void remove_pending_for_source_fd(int source_fd);
static void cancel_consultants_for_source_fd(int source_fd);
static void shutdown_all_children(void);
static void free_pending_lookups(void);
static void cancel_all_consultants(void);
static void cleanup_node_resources(void);

static int node_reply_fd = -1;
static int parent_read_fd = -1;
static int parent_write_fd = -1;
static KVPair *local_table = NULL;
static Child *children = NULL;
static PendingLookup *pending_lookups = NULL;
static char *consultant_path = NULL;
static ConsultantRun *consultant_runs = NULL;

int main(int argc, char *argv[]) {
  // TODO: Determine whether the current process is SP main.
  //       After that, you may want to make the following code the same for both
  //       SP main and SP child processes. Therefore, you will set some
  //       variables here.
  bool is_root;

  int command_fd;
  int reply_fd;

  char *command_fifo_path = NULL;
  char *reply_fifo_path = NULL;

  if (argc == 1) {
    // SP main
    is_root = true;

    command_fd = STDIN_FILENO;
    reply_fd = STDOUT_FILENO;
    node_reply_fd = reply_fd;

    const char *initial_consultant = getenv("JUDGE_CONSULTANT");
    if (initial_consultant == NULL) {
      fprintf(stderr, "JUDGE_CONSULTANT is not set\n");
      return 1;
    }

    consultant_path = strdup(initial_consultant);
    if (consultant_path == NULL) {
      return 1;
    }

  } else if (argc == 5) { // ./sp <command_fifo> <reply_fifo> <parent_read_fd> <parent_write_fd>
    // Child node
    is_root = false;

    command_fifo_path = argv[1];
    reply_fifo_path = argv[2];

    if (parse_fd_arg(argv[3], &parent_read_fd) < 0 ||
        parse_fd_arg(argv[4], &parent_write_fd) < 0) {
      fprintf(stderr, "Invalid parent pipe fd\n");
      return 1;
    }

    // parent_read_fd, parent_write_fd must be closed after exec()
    if (fcntl(parent_read_fd, F_SETFD, FD_CLOEXEC) < 0 ||
        fcntl(parent_write_fd, F_SETFD, FD_CLOEXEC) < 0) {
      perror("fcntl FD_CLOEXEC");
      return 1;
    }

    // Spec requires both FIFOs to be created before either one is opened.
    if (mkfifo(command_fifo_path, 0600) < 0) {
      perror("mkfifo command FIFO");
      return 1;
    }
    if (mkfifo(reply_fifo_path, 0600) < 0) {
      perror("mkfifo reply FIFO");
      unlink(command_fifo_path);
      return 1;
    }

    // Child reads commands from command FIFO.
    // O_CLOEXEC prevents future exec()ed descendents.
    command_fd = open(command_fifo_path, O_RDONLY | O_CLOEXEC);
    if (command_fd < 0) {
      perror("open command FIFO");
      unlink(command_fifo_path);
      unlink(reply_fifo_path);
      return 1;
    }

    // Child writes fetch repliese to reply FIFO.
    reply_fd = open(reply_fifo_path, O_WRONLY | O_CLOEXEC);

    if (reply_fd < 0) {
      perror("open reply FIFO");
      close(command_fd);
      unlink(command_fifo_path);
      unlink(reply_fifo_path);
      return 1;
    }

    unlink(command_fifo_path);
    unlink(reply_fifo_path);

    node_reply_fd = reply_fd;

  } else {
    fprintf(stderr, "Usage: ./sp [command_fifo reply_fifo]\n");
    return 1;
  }

  // end TODO

  InputBuffer command_input = {.buf = NULL, .len = 0, .cap = 0};

  InputBuffer parent_input = {.buf = NULL, .len = 0, .cap = 0};

  while (1) {
    // TODO: poll the STDIO/FIFO for commands.
    struct pollfd *pfds = NULL;
    Child **child_map = NULL;
    ConsultantRun **consultant_map = NULL;
    nfds_t nfds = 0;

    if (build_pollfds(command_fd, &pfds, &child_map, &consultant_map, &nfds) < 0) {
      free(command_input.buf);
      free(parent_input.buf);
      return 1;
    }

    int ready;

    do {
      ready = poll(pfds, nfds, -1);
    } while (ready < 0 && errno == EINTR);

    if (ready < 0) {
        perror("poll");
        free(pfds);
        free(child_map);
        free(consultant_map);
        free(command_input.buf);
        free(parent_input.buf);
        return 1;
    }

    // 目前先只處理 pfds[0]，也就是 command_fd

    if (pfds[0].revents & (POLLIN | POLLHUP)) {
      int status = append_input(command_fd, &command_input);

      if (status < 0) {
        perror("read command");

        free(pfds);
        free(child_map);
        free(consultant_map);
        free(command_input.buf);
        free(parent_input.buf);

        return 1;
      }

      if (status == 0) { // EOF
        if (is_root) {
          kill_handler(NULL, 0);
        }

        free(pfds);
        free(child_map);
        free(consultant_map);
        break;
      }

      while (1) {
        char *line = NULL;
        int result = pop_line(&command_input, &line);

        if (result < 0) {
          free(pfds);
          free(child_map);
          free(consultant_map);
          free(command_input.buf);
          free(parent_input.buf);
          return 1;
        }

        if (result == 0) {
          break;
        }

        Command command = {.buf = NULL, .len = 0, .type = UNKNOWN};

        if (classify_command(line, &command) < 0) {
          fprintf(stderr, "Unknown command: %s\n", line);
          free(line);
          continue;
        }

        command_handler(&command);

        free(line);
      }
    }

    if (parent_read_fd >= 0 && (pfds[1].revents & (POLLIN | POLLHUP))) {

      int status = append_input(parent_read_fd, &parent_input);

      if (status < 0) {
        perror("read parent");

        free(pfds);
        free(child_map);
        free(consultant_map);
        free(command_input.buf);
        free(parent_input.buf);

        return 1;
      }

      if (status == 0) {
        shutdown_all_children();
        cleanup_node_resources();

        free(pfds);
        free(child_map);
        free(consultant_map);

        free(command_input.buf);
        free(parent_input.buf);

        break;
      }

      while (1) {
          char *line = NULL;
          int result = pop_line(&parent_input, &line);

          if (result < 0) {
              free(pfds);
              free(child_map);
              free(consultant_map);
              free(command_input.buf);
              free(parent_input.buf);
              return 1;
          }

          if (result == 0) {
              break;
          }

          InternalCommand command = {.buf = NULL, .len = 0, .type = INTERNAL_UNKNOWN};

          if (classify_internal_command(line, &command) < 0) {
              fprintf(stderr, "Unknown internal command from parent: %s\n",
                      line);
              free(line);
              continue;
          }

          if (command.type == INTERNAL_FOUND) {
            if (handle_found(command.buf, command.len) < 0) {
              free(line);
              free(pfds);
              free(child_map);
              free(consultant_map);
              free(command_input.buf);
              free(parent_input.buf);
              return 1;
            }
          }

          free(line);
      }
    }

    for (nfds_t i = 0; i < nfds; i++) {
      if (child_map[i] == NULL) {
        continue;
      }

      if (!(pfds[i].revents & (POLLIN | POLLHUP))) {
        continue;
      }

      Child *child = child_map[i];

      int status = append_input(child->read_fd, &child->input);

      if (status < 0) {
        perror("read child");

        free(pfds);
        free(child_map);
        free(consultant_map);
        free(command_input.buf);
        free(parent_input.buf);

        return 1;
      }

      if (status == 0) {
        // Child pipe EOF.
        remove_child(child);
        continue;
      }

      while (1) {
        char *line = NULL;
        int result = pop_line(&child->input, &line);

        if (result < 0) {
          free(pfds);
          free(child_map);
          free(consultant_map);
          free(command_input.buf);
          free(parent_input.buf);

          return 1;
        }

        if (result == 0) {
          break;
        }

        InternalCommand command = {.buf = NULL, .len = 0, .type = INTERNAL_UNKNOWN};

        if (classify_internal_command(line, &command) < 0) {
          fprintf(stderr, "Unknown internal command from child: %s\n", line);
          free(line);
          continue;
        }

        if (command.type == INTERNAL_LOOKUP) {
          if (handle_lookup(command.buf, command.len, child->write_fd) < 0) {
            free(line);
            free(pfds);
            free(child_map);
            free(consultant_map);
            free(command_input.buf);
            free(parent_input.buf);

            return 1;
          }
        }

        free(line);
      }
    }

    for (nfds_t i = 0; i < nfds; i++) {
      if (consultant_map[i] == NULL) {
        continue;
      }

      if (!(pfds[i].revents & (POLLIN | POLLHUP))) {
        continue;
      }

      ConsultantRun *run = consultant_map[i];

      if (handle_consultant_event(run) < 0) {
        free(pfds);
        free(child_map);
        free(consultant_map);
        free(command_input.buf);
        free(parent_input.buf);

        return 1;
      }
    }

    free(pfds);
    free(child_map);
    free(consultant_map);
  }

  free(command_input.buf);
  free(parent_input.buf);

  return 0;
}

int command_handler(Command *cmd) {
  switch (cmd->type) {
  case CREATE:
    create_handler(cmd->buf, cmd->len);
    break;
  case STORE:
    store_handler(cmd->buf, cmd->len);
    break;
  case DELETE:
    delete_handler(cmd->buf, cmd->len);
    break;
  case FETCH:
    fetch_handler(cmd->buf, cmd->len);
    break;
  case KILL:
    kill_handler(cmd->buf, cmd->len);
    break;
  case UPDATE:
    update_handler(cmd->buf, cmd->len);
    break;
  default:
    fprintf(stderr, "Unknown command type\n");
    return -1;
  }
  return 0;
}

int create_handler(char *buf, size_t len) {
  // TODO: Implement the CREATE command handler.
  // create <command-fifo> <reply-fifo>
  CreateArgs args;
  if (parse_create_args(buf, len, &args) < 0) {
    return -1;
  }

  int parent_to_child[2];
  int child_to_parent[2];

  if (pipe(parent_to_child) < 0) {
    perror("pipe parent_to_child");

    free(args.command_fifo);
    free(args.reply_fifo);
    return -1;
  }

  if (pipe(child_to_parent) < 0) {
    perror("pipe child_to_parent");

    free(args.command_fifo);
    free(args.reply_fifo);

    close(parent_to_child[0]);
    close(parent_to_child[1]);
    return -1;
  }

  pid_t pid = fork();

  if (pid < 0) {
    perror("fork");

    close(parent_to_child[0]);
    close(parent_to_child[1]);
    close(child_to_parent[0]);
    close(child_to_parent[1]);

    free(args.command_fifo);
    free(args.reply_fifo);
    return -1;
  }

  if (pid == 0) { // child
    close(parent_to_child[1]);
    close(child_to_parent[0]);

    char read_fd_str[32];
    char write_fd_str[32];

    snprintf(read_fd_str, sizeof(read_fd_str), "%d", parent_to_child[0]);
    snprintf(write_fd_str, sizeof(write_fd_str), "%d", child_to_parent[1]);

    char *child_argv[] = {"./sp", args.command_fifo, args.reply_fifo, read_fd_str, write_fd_str, NULL};

    execv("./sp", child_argv);

    perror("execv");
    _exit(1);
  }

  else {          // parent
    close(parent_to_child[0]);
    close(child_to_parent[1]);

    Child *child = (Child*)malloc(sizeof(Child));

    if (child == NULL) {
      close(parent_to_child[1]);
      close(child_to_parent[0]);

      kill(pid, SIGTERM);
      waitpid(pid, NULL, 0);

      free(args.command_fifo);
      free(args.reply_fifo);
      return -1;
    }

    child->pid = pid;
    child->read_fd = child_to_parent[0];
    child->write_fd = parent_to_child[1];

    child->input.buf = NULL;
    child->input.len = 0;
    child->input.cap = 0;

    // ⭐️
    if (fcntl(child->read_fd, F_SETFD, FD_CLOEXEC) < 0 ||
        fcntl(child->write_fd, F_SETFD, FD_CLOEXEC) < 0) {
          // need to handle rollback
          close(child->read_fd);
          close(child->write_fd);

          kill(pid, SIGTERM);
          waitpid(pid, NULL, 0);

          free(child);
          free(args.command_fifo);
          free(args.reply_fifo);

          return -1;
    }

    child->next = children;
    children = child;

    free(args.command_fifo);
    free(args.reply_fifo);
  }

  return 0;
}

int store_handler(char *buf, size_t len) {
  // TODO: Implement the STORE command handler.
  // store key value
  KeyValueArgs args;
  if (parse_store_args(buf, len, &args) < 0) {
    return -1;
  }

  KVPair *pair = find_pair(args.key, args.key_len);

  if (pair != NULL) { // existing key replacement
    char *new_value = malloc(args.value_len + 1);

    if (new_value == NULL) {
      return -1;
    }

    memcpy(new_value, args.value, args.value_len);
    new_value[args.value_len] = '\0';

    free(pair->value);

    pair->value = new_value;
    pair->value_len = args.value_len;

    return 0;
  }
  
  else {
    char *new_key = malloc(args.key_len + 1);
    if (new_key == NULL) {
      return -1;
    }

    char *new_value = malloc(args.value_len + 1);
    if (new_value == NULL) {
      free(new_key);
      return -1;
    }

    memcpy(new_key, args.key, args.key_len);
    new_key[args.key_len] = '\0';

    memcpy(new_value, args.value, args.value_len);
    new_value[args.value_len] = '\0';

    KVPair *new_pair = (KVPair*)malloc(sizeof(KVPair));
    if (new_pair == NULL) {
      free(new_key);
      free(new_value);
      return -1;
    }

    new_pair->key = new_key;
    new_pair->key_len = args.key_len;

    new_pair->value = new_value;
    new_pair->value_len = args.value_len;

    new_pair->next = local_table;
    local_table = new_pair;
  }

  return 0;
}

int delete_handler(char *buf, size_t len) {
  // TODO: Implement the DELETE command handler.
  // delete key
  KVPair *prev = NULL;
  KVPair *cur = local_table;

  while (cur != NULL) {
    if (len == cur->key_len && memcmp(buf, cur->key, len) == 0) {
      if (prev == NULL) {
        local_table = cur->next;
      } else {
        prev->next = cur->next;
      }

      free(cur->key);
      free(cur->value);
      free(cur);

      return 0;
    }

    prev = cur;
    cur = cur->next;
  }

  return 0;
}

int fetch_handler(char *buf, size_t len) {
  // TODO: Implement the FETCH command handler.
  // fetch 3f key (3f is the hash chosen by the judge)
  FetchArgs args;

  if (parse_fetch_args(buf, len, &args) < 0) {
    return -1;
  }

  KVPair *pair = find_pair(args.key, args.key_len);

  if (pair != NULL) { // local hit
    if (write_all(node_reply_fd, args.hash, args.hash_len) < 0 ||
        write_all(node_reply_fd, " ", 1) < 0 ||
        write_all(node_reply_fd, pair->value, pair->value_len) < 0 ||
        write_all(node_reply_fd, "\n", 1) < 0) {
      return -1;
    }
    return 0;
  }

  // local miss
  if (parent_write_fd >= 0) { // not the root
    if (add_pending_lookup(args.hash, args.hash_len, PENDING_FROM_LOCAL, -1) < 0) {
      return -1;
    }

    if (write_all(parent_write_fd, "LOOKUP ", 7) < 0 ||
        write_all(parent_write_fd, args.hash, args.hash_len) < 0 ||
        write_all(parent_write_fd, " ", 1) < 0 ||
        write_all(parent_write_fd, args.key, args.key_len) < 0 ||
        write_all(parent_write_fd, "\n", 1) < 0) {
      int dummy_fd;
      PendingSourceType dummy_type;
      take_pending_lookup(args.hash, args.hash_len, &dummy_type, &dummy_fd);
      return -1;
    }
  }

  else { // the root (SP main asks consultant)
    if (start_consultant_lookup(args.hash, args.hash_len, args.key, args.key_len, PENDING_FROM_LOCAL, -1) < 0) {
      return -1;
    }
  }
  
  return 0;
}

int kill_handler(char *buf, size_t len) {
  // TODO: Implement the KILL command handler.
  // kill
  (void)buf;
  (void)len;

  shutdown_all_children();
  cleanup_node_resources();

  exit(0);
}

int update_handler(char *buf, size_t len) {
  // TODO: Implement the UPDATE command handler.
  // update /x/newx
  struct stat st;

  // 1. Make a NULL-terminated copy of the path.
  char *new_path = malloc(len + 1);
  if (new_path == NULL) {
    return -1;
  }

  memcpy(new_path, buf, len);
  new_path[len] = '\0';

  // 2. The path must exists.
  if (stat(new_path, &st) < 0) {
    free(new_path);
    return 0;
  }

  // 3. It must be a regular file.
  if (!S_ISREG(st.st_mode)) {
    free(new_path);
    return 0;
  }

  // 4. It must be executable.
  if (access(new_path, X_OK) < 0) {
    free(new_path);
    return 0;
  }

  // 5. Accept the new consultant.
  free(consultant_path);
  consultant_path = new_path;

  return 0;
}

static int ensure_capacity(char **buf, size_t *cap, size_t needed) {
  if (*cap >= needed) {
    return 0;
  }

  size_t new_cap = (*cap == 0) ? 128 : *cap;
  while (new_cap < needed) {
    new_cap *= 2;
  }

  char *new_buf = realloc(*buf, new_cap);

  if (new_buf == NULL) {
    return -1;
  }

  *buf = new_buf;
  *cap = new_cap;

  return 0;
}

static int append_input(int fd, InputBuffer *input) {
  char temp[4096];

  ssize_t n;

  do {
    n = read(fd, temp, sizeof(temp));
  } while (n < 0 && errno == EINTR);

  if (n < 0) {
    return -1;
  }

  if (n == 0) {
    return 0;
  }

  if (ensure_capacity(&input->buf,
                      &input->cap,
                      input->len + (size_t)n + 1) < 0) {
    return -1;
  }

  memcpy(input->buf + input->len, temp, (size_t)n);

  input->len += (size_t)n;
  input->buf[input->len] = '\0';

  return 1;
}

static int pop_line(InputBuffer *input, char **line_out) {
  char *newline = memchr(input->buf, '\n', input->len);

  if (newline == NULL) {
    return 0;
  }

  size_t line_len = (size_t)(newline - input->buf);

  char *line = malloc(line_len + 1);

  if (line == NULL) {
    return -1;
  }

  memcpy(line, input->buf, line_len);
  line[line_len] = '\0';

  size_t consumed = line_len + 1;
  size_t remaining = input->len - consumed;

  memmove(input->buf,
          input->buf + consumed,
          remaining);

  input->len = remaining;
  input->buf[remaining] = '\0';

  *line_out = line;

  return 1;
}
static int classify_command(char *line, Command *cmd) {
  if (strncmp(line, "store ", 6) == 0) {
    cmd->type = STORE;
    cmd->buf = line + 6;
    cmd->len = strlen(cmd->buf);
    return 0;
  }

  if (strncmp(line, "delete ", 7) == 0) {
    cmd->type = DELETE;
    cmd->buf = line + 7;
    cmd->len = strlen(cmd->buf);
    return 0;
  }

  if (strncmp(line, "fetch ", 6) == 0) {
    cmd->type = FETCH;
    cmd->buf = line + 6;
    cmd->len = strlen(cmd->buf);
    return 0;
  }

  if (strncmp(line, "create ", 7) == 0) {
    cmd->type = CREATE;
    cmd->buf = line + 7;
    cmd->len = strlen(cmd->buf);
    return 0;
  }

  if (strncmp(line, "update ", 7) == 0) {
    cmd->type = UPDATE;
    cmd->buf = line + 7;
    cmd->len = strlen(cmd->buf);
    return 0;
  }

  if (strcmp(line, "kill") == 0) {
    cmd->type = KILL;
    cmd->buf = line + 4;
    cmd->len = 0;
    return 0;
  }

  cmd->type = UNKNOWN;
  cmd->buf = line;
  cmd->len = strlen(line);
  return -1;
}

static int classify_internal_command(char *line, InternalCommand *cmd){
  if (strncmp(line, "LOOKUP ", 7) == 0) {
    cmd->type = INTERNAL_LOOKUP;
    cmd->buf = line + 7;
    cmd->len = strlen(cmd->buf);
    return 0;
  }

  if (strncmp(line, "FOUND ", 6) == 0) {
    cmd->type = INTERNAL_FOUND;
    cmd->buf = line + 6;
    cmd->len = strlen(cmd->buf);
    return 0;
  }

  cmd->type = INTERNAL_UNKNOWN;
  cmd->buf = line;
  cmd->len = strlen(line);
  return -1;
}

static int parse_store_args(char *buf, size_t len, KeyValueArgs *args) {
  char *separator = memchr(buf, ' ', len);

  if (separator == NULL) {
    return -1;
  }

  args->key = buf;
  args->key_len = (size_t)(separator - buf);

  args->value = separator + 1;
  args->value_len = len - args->key_len - 1;

  if (args->key_len == 0 || args->value_len == 0) {
    return -1;
  }

  return 0;
}

static int parse_fetch_args(char *buf, size_t len, FetchArgs *args) {
  char *separator = memchr(buf, ' ', len);

  if (separator == NULL) {
    return -1;
  }

  args->hash = buf;
  args->hash_len = (size_t)(separator - buf);

  args->key = separator + 1;
  args->key_len = len - args->hash_len - 1;

  if (args->hash_len == 0 || args->key_len == 0) {
    return -1;
  }

  return 0;
}

static int parse_create_args(char *buf, size_t len, CreateArgs *args) {
  char *separator = memchr(buf, ' ', len);

  if (separator == NULL) {
    return -1;
  }

  size_t command_fifo_len = (size_t)(separator - buf);
  size_t reply_fifo_len = (size_t)(len - command_fifo_len - 1);

  if (command_fifo_len == 0 || reply_fifo_len == 0) {
    return -1;
  }

  char *command_fifo = malloc(command_fifo_len + 1);
  if (command_fifo == NULL) {
    return -1;
  }

  char *reply_fifo = malloc(reply_fifo_len + 1);
  if (reply_fifo == NULL) {
    free(command_fifo);
    return -1;
  }

  memcpy(command_fifo, buf, command_fifo_len);
  command_fifo[command_fifo_len] = '\0';

  memcpy(reply_fifo, separator + 1, reply_fifo_len);
  reply_fifo[reply_fifo_len] = '\0';

  args->command_fifo = command_fifo;
  args->command_fifo_len = command_fifo_len;
  args->reply_fifo = reply_fifo;
  args->reply_fifo_len = reply_fifo_len;

  return 0;
}

static int parse_found_args(char* buf, size_t len, FoundArgs *args) {
  char *separator = memchr(buf, ' ', len);

  if (separator == NULL) {
    return -1;
  }

  args->hash = buf;
  args->hash_len = (size_t)(separator - buf);
  args->value = separator + 1;
  args->value_len = (size_t)(len - args->hash_len - 1);

  if (args->hash_len == 0 || args->value_len == 0) {
    return -1;
  }

  return 0;
}

static int parse_fd_arg(const char *str, int *fd_out) {
  char *end;
  errno = 0;

  long val = strtol(str, &end, 10);
  if (errno != 0 || end == str || *end != '\0' || val < 0 || val > INT_MAX) {
    return -1;
  }

  *fd_out = (int)val;
  return 0;
}

static int write_all(int fd, const char *buf, size_t len) {
  size_t written = 0;
  while (written < len) {
    ssize_t n = write(fd, buf + written, len - written);

    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      return -1;
    }

    written += (size_t)n;
  }

  return 0;
}

static int add_pending_lookup(const char *hash, size_t hash_len, PendingSourceType source_type, int source_fd) {
  PendingLookup *new_pending = malloc(sizeof(PendingLookup));
  if (new_pending == NULL) {
    return -1;
  }

  char *hash_str = malloc(hash_len + 1);
  if (hash_str == NULL) {
    free(new_pending);
    return -1;
  }

  memcpy(hash_str, hash, hash_len);
  hash_str[hash_len] = '\0';

  new_pending->hash = hash_str;
  new_pending->hash_len = hash_len;
  new_pending->source_type = source_type;
  new_pending->source_fd = source_fd;

  new_pending->next = pending_lookups;
  pending_lookups = new_pending;

  return 0;
}

static int take_pending_lookup(const char *hash, size_t hash_len, PendingSourceType *source_type_out, int *source_fd_out) {
  PendingLookup *prev = NULL;
  PendingLookup *cur = pending_lookups;

  while (cur != NULL) {
    if (cur->hash_len == hash_len && memcmp(cur->hash, hash, hash_len) == 0) {
      if (prev == NULL) {
        pending_lookups = cur->next;
      } else {
        prev->next = cur->next;
      }
      
      *source_type_out = cur->source_type;
      *source_fd_out = cur->source_fd;
      free(cur->hash);
      free(cur);

      return 0;
    }

    prev = cur;
    cur = cur->next;
  }

  return -1;
}

static int handle_lookup(char *buf, size_t len, int source_write_fd) {
  FetchArgs args;
  if (parse_fetch_args(buf, len, &args) < 0) {
    return -1;
  }

  KVPair *pair = find_pair(args.key, args.key_len);

  if (pair != NULL) { // local hit
    if (write_all(source_write_fd, "FOUND ", 6) < 0 ||
        write_all(source_write_fd, args.hash, args.hash_len) < 0 ||
        write_all(source_write_fd, " ", 1) < 0 ||
        write_all(source_write_fd, pair->value, pair->value_len) < 0 ||
        write_all(source_write_fd, "\n", 1) < 0) {
      return -1;
    }

    return 0;
  }

  // local miss
  if (parent_write_fd >= 0) { // not a root node
    if (add_pending_lookup(args.hash, args.hash_len, PENDING_FROM_CHILD, source_write_fd) < 0) {
      return -1;
    }

    if (write_all(parent_write_fd, "LOOKUP ", 7) < 0 ||
        write_all(parent_write_fd, args.hash, args.hash_len) < 0 ||
        write_all(parent_write_fd, " ", 1) < 0 ||
        write_all(parent_write_fd, args.key, args.key_len) < 0 ||
        write_all(parent_write_fd, "\n", 1) < 0) {
      int dummy_fd;
      PendingSourceType dummy_type;
      take_pending_lookup(args.hash, args.hash_len, &dummy_type, &dummy_fd);
      return -1;
    }

    return 0;
  }

  else { // root
    if (start_consultant_lookup(args.hash, args.hash_len, args.key, args.key_len, PENDING_FROM_CHILD, source_write_fd) < 0) {
      return -1;
    }
  }

  return 0;
}

static int handle_found(char *buf, size_t len) {
  FoundArgs args;
  if (parse_found_args(buf, len, &args) < 0) {
    return -1;
  }

  PendingSourceType source_type;
  int source_write_fd;
  if (take_pending_lookup(args.hash, args.hash_len, &source_type, &source_write_fd) < 0) {
    return -1;
  }

  if (source_type == PENDING_FROM_CHILD) {
    if (write_all(source_write_fd, "FOUND ", 6) < 0 ||
        write_all(source_write_fd, args.hash, args.hash_len) < 0 ||
        write_all(source_write_fd, " ", 1) < 0 ||
        write_all(source_write_fd, args.value, args.value_len) < 0 ||
        write_all(source_write_fd, "\n", 1) < 0) {
      return -1;
    }
    return 0;

  } else if (source_type == PENDING_FROM_LOCAL) {
    if (write_all(node_reply_fd, args.hash, args.hash_len) < 0 ||
        write_all(node_reply_fd, " ", 1) < 0 ||
        write_all(node_reply_fd, args.value, args.value_len) < 0 ||
        write_all(node_reply_fd, "\n", 1) < 0) {
      return -1;
    }
    return 0;

  } else {
    return -1;
  }
}

static KVPair *find_pair(const char *key, size_t key_len) {
  KVPair *cur = local_table;

  while (cur != NULL) {
    if (cur->key_len == key_len && memcmp(cur->key, key, key_len) == 0) {
      return cur;
    }

    cur = cur->next;
  }

  return NULL;
}

static void free_local_table(void) {
  KVPair *cur = local_table;

  while (cur != NULL) {
    KVPair *next = cur->next;

    free(cur->key);
    free(cur->value);
    free(cur);

    cur = next;
  }

  local_table = NULL;
}

static size_t count_children(void) {
  size_t count = 0;
  Child *cur = children;

  while (cur != NULL) {
    count++;
    cur = cur->next;
  }

  return count;
}

static size_t count_consultants(void) {
  size_t count = 0;
  ConsultantRun *cur = consultant_runs;
  
  while (cur != NULL) {
    count++;
    cur = cur->next;
  }

  return count;
}

static int build_pollfds(int command_fd, struct pollfd **pfds_out, Child ***child_map_out,ConsultantRun ***consultant_map_out , nfds_t *nfds_out) {
  nfds_t nfds = 1 + (nfds_t)count_children() + (nfds_t)count_consultants();

  if (parent_read_fd >= 0) {
    nfds++;
  }

  struct pollfd *pfds = malloc(nfds * sizeof(*pfds));
  if (pfds == NULL) {
    return -1;
  }

  Child **child_map = malloc(nfds * sizeof(*child_map));
  if (child_map == NULL) {
    free(pfds);
    return -1;
  }

  ConsultantRun **consultant_map = malloc(nfds * sizeof(*consultant_map));
  if (consultant_map == NULL) {
    free(pfds);
    free(child_map);
    return -1;
  }

  for (nfds_t i = 0; i < nfds; i++) {
    pfds[i].fd = -1;
    pfds[i].events = POLLIN;
    pfds[i].revents = 0;

    child_map[i] = NULL;
    consultant_map[i] = NULL;
  }

  nfds_t index = 0;

  // Judge command channel
  pfds[index].fd = command_fd;
  index++;

  // Parent -> current node
  if (parent_read_fd >= 0) {
    pfds[index].fd = parent_read_fd;
    index++;
  }

  // Children -> current node
  Child *cur = children;
  while (cur != NULL) {
    pfds[index].fd = cur->read_fd;
    child_map[index] = cur;

    index++;
    cur = cur->next;
  }

  ConsultantRun *run = consultant_runs;
  while (run != NULL) {
    pfds[index].fd = run->read_fd;
    consultant_map[index] = run;

    index++;
    run = run->next;
  }

  *pfds_out = pfds;
  *child_map_out = child_map;
  *consultant_map_out = consultant_map;
  *nfds_out = nfds;

  return 0;
}

static int start_consultant(const char *path, pid_t *pid_out, int *write_fd_out, int *read_fd_out) {
  int to_consultant[2];
  int from_consultant[2];

  if (pipe(to_consultant) < 0) {
    return -1;
  }

  if (pipe(from_consultant) < 0) {
    close(to_consultant[0]);
    close(to_consultant[1]);
    return -1;
  }

  pid_t pid = fork();

  if (pid < 0) {
    close(to_consultant[0]);
    close(to_consultant[1]);
    close(from_consultant[0]);
    close(from_consultant[1]);
    return -1;
  }

  if (pid == 0) {
    if (dup2(to_consultant[0], STDIN_FILENO) < 0 || dup2(from_consultant[1], STDOUT_FILENO) < 0) {
      _exit(1);
    }
    
    close(to_consultant[0]);
    close(to_consultant[1]);
    close(from_consultant[0]);
    close(from_consultant[1]);

    char *const child_argv[] = {(char *)path, NULL};
    execv(path, child_argv);

    _exit(1);
  }

  else {
    close(to_consultant[0]);
    close(from_consultant[1]);

    if (fcntl(to_consultant[1], F_SETFD, FD_CLOEXEC) < 0 ||
        fcntl(from_consultant[0], F_SETFD, FD_CLOEXEC) < 0) {
      close(to_consultant[1]);
      close(from_consultant[0]);

      kill(pid, SIGTERM);
      waitpid(pid, NULL, 0);

      return -1;
    }

    *pid_out = pid;
    *write_fd_out = to_consultant[1];
    *read_fd_out = from_consultant[0];

    return 0;
  }
}

static int start_consultant_lookup(const char *hash, size_t hash_len, const char *key, size_t key_len, PendingSourceType source_type, int source_fd) {
  pid_t pid;
  int write_fd;
  int read_fd;

  if (start_consultant(consultant_path, &pid, &write_fd, &read_fd) < 0) {
    return -1;
  }

  if (write_all(write_fd, key, key_len) < 0 ||
      write_all(write_fd, "\n", 1) < 0) {
    close(write_fd);
    close(read_fd);
    waitpid(pid, NULL, 0);
    return -1;
  }

  close(write_fd);

  ConsultantRun *run = malloc(sizeof(*run));
  if (run == NULL) {
    close(read_fd);
    waitpid(pid, NULL, 0);
    return -1;
  }

  run->hash = malloc(hash_len + 1);
  if (run->hash == NULL) {
    free(run);
    close(read_fd);
    waitpid(pid, NULL, 0);
    return -1;
  }

  run->key = malloc(key_len + 1);
  if (run->key == NULL) {
    free(run->hash);
    free(run);
    close(read_fd);
    waitpid(pid, NULL, 0);
    return -1;
  }

  memcpy(run->hash, hash, hash_len);
  run->hash[hash_len] = '\0';

  memcpy(run->key, key, key_len);
  run->key[key_len] = '\0';

  run->hash_len = hash_len;
  run->key_len = key_len;

  run->pid = pid;
  run->read_fd = read_fd;

  run->input.buf = NULL;
  run->input.len = 0;
  run->input.cap = 0;

  run->source_type = source_type;
  run->source_fd = source_fd;

  run->next = consultant_runs;
  consultant_runs = run;

  return 0;
}

static int restart_consultant_run(ConsultantRun *run) {
  pid_t pid;
  int write_fd;
  int read_fd;

  if (start_consultant(consultant_path, &pid, &write_fd, &read_fd) < 0) {
    return -1;
  }

  if (write_all(write_fd, run->key, run->key_len) < 0 ||
      write_all(write_fd, "\n", 1) < 0) {
    close(write_fd);
    close(read_fd);
    waitpid(pid, NULL, 0);
    return -1;
  }

  close(write_fd);

  run->pid = pid;
  run->read_fd = read_fd;

  free(run->input.buf);
  run->input.buf = NULL;
  run->input.len = 0;
  run->input.cap = 0;

  return 0;
}

static void remove_consultant_run(ConsultantRun *target) {
  ConsultantRun **cur = &consultant_runs;

  while (*cur != NULL) {
    if (*cur == target) {
      *cur = target->next;

      close(target->read_fd);

      free(target->input.buf);
      free(target->hash);
      free(target->key);
      free(target);

      return;
    }

    cur = &(*cur)->next;
  }
}

static int handle_consultant_event(ConsultantRun *run) {
  int status = append_input(run->read_fd, &run->input);

  if (status < 0) {
    return -1;
  }

  if (status == 0) {
    // EOF before a complete successful reply:
    // this consultant run failed.

    close(run->read_fd);
    waitpid(run->pid, NULL, 0);

    if (restart_consultant_run(run) < 0) {
      return -1;
    }

    return 0;
  }

  char *line = NULL;
  int result = pop_line(&run->input, &line);

  if (result < 0) {
    return -1;
  }

  if (result == 0) {
    // We have only part of the reply.
    // Keep run->input and wait for the next poll event.
    return 0;
  }

  // We got one complete line.

  if (strncmp(line, "Ok: ", 4) == 0) {
    const char *value = line + 4;
    size_t value_len = strlen(value);

    if (value_len == 0) {
      free(line);

      close(run->read_fd);
      waitpid(run->pid, NULL, 0);

      if (restart_consultant_run(run) < 0) {
        return -1;
      }

      return 0;
    }

    if (run->source_type == PENDING_FROM_LOCAL) {
      if (write_all(node_reply_fd, run->hash, run->hash_len) < 0 ||
          write_all(node_reply_fd, " ", 1) < 0 ||
          write_all(node_reply_fd, value, value_len) < 0 ||
          write_all(node_reply_fd, "\n", 1) < 0) {
        free(line);
        return -1;
      }
    }

    else if (run->source_type == PENDING_FROM_CHILD) {
      if (write_all(run->source_fd, "FOUND ", 6) < 0 ||
          write_all(run->source_fd, run->hash, run->hash_len) < 0 ||
          write_all(run->source_fd, " ", 1) < 0 ||
          write_all(run->source_fd, value, value_len) < 0 ||
          write_all(run->source_fd, "\n", 1) < 0) {
        free(line);
        return -1;
      }
    }

    else {
      free(line);
      return -1;
    }

    free(line);

    waitpid(run->pid, NULL, 0);
    remove_consultant_run(run);

    return 0;
  }

  // Err: ... or malformed response → retry.
  free(line);

  close(run->read_fd);
  waitpid(run->pid, NULL, 0);

  if (restart_consultant_run(run) < 0) {
    return -1;
  }

  return 0;
}

static void remove_child(Child *target) {
  Child **cur = &children;

  while (*cur != NULL) {
    if (*cur == target) {
      *cur = target->next;

      /*
       * Anything waiting to reply to this child
       * is no longer useful.
       */
      remove_pending_for_source_fd(target->write_fd);
      cancel_consultants_for_source_fd(target->write_fd);

      close(target->read_fd);
      close(target->write_fd);

      while (waitpid(target->pid, NULL, 0) < 0) {
        if (errno == EINTR) {
          continue;
        }

        if (errno != ECHILD) {
          perror("waitpid child");
        }
        break;
      }

      free(target->input.buf);
      free(target);

      return;
    }

    cur = &(*cur)->next;
  }
}

static void remove_pending_for_source_fd(int source_fd) {
  PendingLookup **cur = &pending_lookups;

  while (*cur != NULL) {
    PendingLookup *pending = *cur;

    if (pending->source_type == PENDING_FROM_CHILD &&
        pending->source_fd == source_fd) {

      *cur = pending->next;

      free(pending->hash);
      free(pending);

      continue;
    }

    cur = &pending->next;
  }
}

static void cancel_consultants_for_source_fd(int source_fd) {
  ConsultantRun **cur = &consultant_runs;

  while (*cur != NULL) {
    ConsultantRun *run = *cur;

    if (run->source_type == PENDING_FROM_CHILD &&
        run->source_fd == source_fd) {

      // Remove this run from the linked list first.
      *cur = run->next;

      // Stop the consultant process if it is still running.
      if (kill(run->pid, SIGTERM) < 0 && errno != ESRCH) {
        perror("kill consultant");
      }

      // Reap the consultant process.
      while (waitpid(run->pid, NULL, 0) < 0) {
        if (errno == EINTR) {
          continue;
        }

        if (errno != ECHILD) {
          perror("waitpid consultant");
        }
        break;
      }

      close(run->read_fd);

      free(run->input.buf);
      free(run->hash);
      free(run->key);
      free(run);

      continue;
    }

    cur = &run->next;
  }
}

static void shutdown_all_children(void) {
  Child *cur = children;

  /*
   * First tell every child that its parent is going away.
   * Closing the write end makes the child see EOF
   * on parent_read_fd.
   */
  while (cur != NULL) {
    if (cur->write_fd >= 0) {
      close(cur->write_fd);
      cur->write_fd = -1;
    }

    cur = cur->next;
  }

  /*
   * Then wait for every child to finish its own subtree cleanup.
   */
  while (children != NULL) {
    Child *child = children;

    while (waitpid(child->pid, NULL, 0) < 0) {
      if (errno == EINTR) {
        continue;
      }

      if (errno != ECHILD) {
        perror("waitpid child");
      }
      break;
    }

    close(child->read_fd);

    free(child->input.buf);

    children = child->next;
    free(child);
  }
}

static void free_pending_lookups(void) {
  PendingLookup *cur = pending_lookups;

  while (cur != NULL) {
    PendingLookup *next = cur->next;

    free(cur->hash);
    free(cur);

    cur = next;
  }

  pending_lookups = NULL;
}

static void cancel_all_consultants(void) {
  ConsultantRun *cur = consultant_runs;

  while (cur != NULL) {
    ConsultantRun *next = cur->next;

    if (kill(cur->pid, SIGTERM) < 0 && errno != ESRCH) {
      perror("kill consultant");
    }

    while (waitpid(cur->pid, NULL, 0) < 0) {
      if (errno == EINTR) {
        continue;
      }

      if (errno != ECHILD) {
        perror("waitpid consultant");
      }
      break;
    }

    if (cur->read_fd >= 0) {
      close(cur->read_fd);
    }

    free(cur->input.buf);
    free(cur->hash);
    free(cur->key);
    free(cur);

    cur = next;
  }

  consultant_runs = NULL;
}

static void cleanup_node_resources(void) {
  free_local_table();
  free_pending_lookups();
  cancel_all_consultants();

  free(consultant_path);
  consultant_path = NULL;

  if (parent_read_fd >= 0) {
    close(parent_read_fd);
    parent_read_fd = -1;
  }

  if (parent_write_fd >= 0) {
    close(parent_write_fd);
    parent_write_fd = -1;
  }

  if (node_reply_fd >= 0 &&
      node_reply_fd != STDOUT_FILENO) {
    close(node_reply_fd);
    node_reply_fd = -1;
  }
}