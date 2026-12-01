CFLAGS ?= -O2 -g
CFLAGS += -Wall -Wextra
THREAD_FLAGS = -pthread

OBJECTS = main.o operations.o start.o program.o spool.o queue.o protocol_header.o connection.o basic.o frame.o

all: program

.PHONY: all clean

program: $(OBJECTS)
	$(CC) $(LDFLAGS) $(THREAD_FLAGS) -o $@ $^ $(LDLIBS)

%.o: %.c
	$(CC) $(CPPFLAGS) $(CFLAGS) $(THREAD_FLAGS) -MMD -MP -c -o $@ $<

clean:
	$(RM) program $(OBJECTS) $(OBJECTS:.o=.d)

-include $(OBJECTS:.o=.d)
