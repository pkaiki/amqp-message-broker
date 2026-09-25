CC=gcc
CFLAGS=-Wall -g

OBJS=operations.o start.o program.o queue.o protocol_header.o connection.o channel.o basic.o frame.o
MAIN=main.c

all: program

.PHONY: clean

program: ${OBJS}
	${CC} ${CFLAGS} -o program ${MAIN} ${OBJS}

operations.o: operations.h
start.o: start.h operations.h program.h queue.h protocol_header.h connection.h channel.h frame.h
program.o: program.h operations.h
queue.o: queue.h operations.h
protocol_header.o: protocol_header.h operations.h
connection.o: connection.h operations.h frame.h
channel.o: channel.h operations.h frame.h
basic.o: basic.h operations.h frame.h
frame.o: frame.h operations.h

clean:
	@rm -f *.o
	@rm -f program
	rm -r filas
