## AUTHOR

**Name:** Rafael Kaiki Sesoko  
**Email:** kaiki.sesoko@gmail.com

## DESCRIPTION

AMQP is a protocol implemented over TCP. AMQP is a messaging protocol used in distributed systems to ensure efficient message exchange between applications in a client-server architecture.

In this AMQP implementation, the client can perform the following operations:

- Queue declaration
- Connection of multiple clients simultaneously
- Client subscription using a Round-Robin scheme
- Publishing messages to a queue
- Client disconnection

## HOW TO RUN

To run the program, the user should type:

`make`

in the terminal and then:

`./program <port>`

replacing `<port>` with the port number on which the server should listen.

The map is composed of walls (`*`), pac-dots (`.`), ghosts (`F`), and empty spaces. Walls and ghosts are optional, but the maze must contain at least one pac-dot and one empty space.

In addition, the central cell must be occupied by Pac-Man and therefore must be empty. For this reason, the map dimensions must be odd.

To delete all files generated during compilation and documentation, the user should type:

`make clean`

Note that the program generates a directory called `filas`, which stores all files required for the program
