CFLAGS ?= -O2 -g
CFLAGS += -Wall -Wextra
THREAD_FLAGS = -pthread
PYTHON ?= python3

OBJECTS = main.o operations.o start.o program.o spool.o queue.o protocol_header.o connection.o basic.o frame.o

all: program

.PHONY: all clean test

program: $(OBJECTS)
	$(CC) $(LDFLAGS) $(THREAD_FLAGS) -o $@ $^ $(LDLIBS)

%.o: %.c
	$(CC) $(CPPFLAGS) $(CFLAGS) $(THREAD_FLAGS) -MMD -MP -c -o $@ $<

test: program
	$(PYTHON) -m unittest discover -s tests -v

clean:
	$(RM) program $(OBJECTS) $(OBJECTS:.o=.d)

-include $(OBJECTS:.o=.d)
