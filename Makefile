CFLAGS ?= -O2 -g
CFLAGS += -Wall

OBJECTS = main.o operations.o start.o program.o queue.o protocol_header.o connection.o channel.o basic.o frame.o

all: program

.PHONY: all clean

program: $(OBJECTS)
	$(CC) $(LDFLAGS) -o $@ $^ $(LDLIBS)

%.o: %.c
	$(CC) $(CPPFLAGS) $(CFLAGS) -MMD -MP -c -o $@ $<

clean:
	$(RM) program $(OBJECTS) $(OBJECTS:.o=.d)

-include $(OBJECTS:.o=.d)
