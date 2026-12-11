
# Hierarchical Key-Value Store
# NTU System Programming — HW2

CC = gcc
CFLAGS = -Wall -Wextra -O2

.PHONY: all clean

all: server sp

server: sp.c sp.h
	$(CC) $(CFLAGS) -o server sp.c

# Child processes are executed as ./sp.
sp: server
	cp server sp

clean:
	rm -f server sp
